package ru.quipy.payments.logic

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.common.utils.NonBlockingOngoingWindow
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    paymentProviderHostPort: String,
    private val token: String,
    metrics: MeterRegistry,
) : PaymentExternalSystemAdapter {
    private val endpoint = "http://$paymentProviderHostPort/external/process".toHttpUrl()
    private val client = OkHttpClient.Builder()
        .retryOnConnectionFailure(false)
        .followRedirects(false)
        .addNetworkInterceptor { chain ->
            val response = chain.proceed(chain.request())
            if (response.code == 503 && response.header("Retry-After") == "0") {
                response.use { throw ExplicitRetry(readOutcome(it)) }
            }
            response
        }
        .readTimeout(Duration.ZERO)
        .build()
    private val started = metrics.counter("payment_provider_requests")
    private val retries = metrics.counter(
        "payment_retries", "service", properties.serviceName, "accountName", properties.accountName,
    )
    private val submissionRecording = metrics.timer("payment_submission_recording")
    private val dispatchWaiting = metrics.timer("payment_dispatch_wait")
    private val providerDuration = metrics.timer("payment_provider_duration")
    private val dispatchBudget = metrics.summary("payment_dispatch_budget_ms")
    private val expiredBeforeDispatch = metrics.counter("payment_expired_before_dispatch")
    private val current = AtomicInteger()
    private val peak = AtomicInteger()
    private val averageMs = properties.averageProcessingTime.toMillis().coerceAtLeast(1)
    private val retryProcessingMs = (averageMs * 0.7).toLong().coerceAtLeast(1)
    private val rateLimiter: SlidingWindowRateLimiter

    init {
        require(properties.rateLimitPerSec > 0 && properties.parallelRequests > 0)
        rateLimiter = SlidingWindowRateLimiter(properties.rateLimitPerSec.toLong(), Duration.ofSeconds(1))
        metrics.gauge("payment_provider_inflight", current)
        metrics.gauge("payment_provider_peak_inflight", peak)
        metrics.gauge("payment_provider_window_limit", this) { it.properties.parallelRequests.toDouble() }
        metrics.gauge("payment_provider_rate_limit", this) { it.properties.rateLimitPerSec.toDouble() }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun performPaymentAsync(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
        beforeDispatch: (() -> Boolean)?,
    ) {
        repeat(MAX_ATTEMPTS) { attempt ->
            val transactionId = UUID.randomUUID()
            val processingMs = if (attempt == 0) averageMs else retryProcessingMs
            val submittedAt = now()
            if (deadline - submittedAt <= processingMs) {
                if (attempt == 0) recordExpired(paymentId, transactionId, paymentStartedAt, submittedAt)
                return
            }

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            submissionRecording.record(Runnable {
                paymentESService.update(paymentId) {
                    it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
                }
            })
            val outcome = dispatchProvider(paymentId, transactionId, amount, deadline, attempt > 0, processingMs, beforeDispatch)
            if (outcome.reason == "Deadline exceeded before dispatch") expiredBeforeDispatch.increment()
            logger.warn("[${properties.accountName}] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${outcome.success}, message: ${outcome.reason}")
            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(outcome.success, now(), transactionId, reason = outcome.reason)
            }

            val delayMs = outcome.retryDelayMs ?: return
            if (attempt + 1 >= MAX_ATTEMPTS || deadline - now() - retryProcessingMs <= delayMs) return
            Thread.sleep(delayMs)
        }
    }

    private fun recordExpired(paymentId: UUID, transactionId: UUID, paymentStartedAt: Long, timestamp: Long) {
        paymentESService.update(paymentId) {
            it.logSubmission(false, transactionId, timestamp, Duration.ofMillis(timestamp - paymentStartedAt))
        }
        paymentESService.update(paymentId) {
            it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded in queue")
        }
    }

    private val ongoingWindow = NonBlockingOngoingWindow(properties.parallelRequests)

    private fun dispatchProvider(
        paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long, retry: Boolean,
        processingMs: Long, beforeDispatch: (() -> Boolean)?,
    ): Outcome {
        val waitingStartedAt = System.nanoTime()
        try {
            val latestStart = deadline - processingMs
            while (now() < latestStart) {
                if (ongoingWindow.putIntoWindow() is NonBlockingOngoingWindow.WindowResponse.Success) {
                    try {
                        if (beforeDispatch != null) {
                            return if (beforeDispatch()) callProvider(paymentId, transactionId, amount, deadline, retry, processingMs)
                            else Outcome(false, "Deadline exceeded before dispatch")
                        }
                        while (now() < latestStart) {
                            if (rateLimiter.tick()) return callProvider(paymentId, transactionId, amount, deadline, retry, processingMs)
                            Thread.sleep(minOf(10L, (latestStart - now()).coerceAtLeast(1)))
                        }
                        return Outcome(false, "Deadline exceeded before dispatch")
                    } finally {
                        ongoingWindow.releaseWindow()
                    }
                }
                Thread.sleep(minOf(10L, (latestStart - now()).coerceAtLeast(1)))
            }
            return Outcome(false, "Deadline exceeded before dispatch")
        } finally {
            dispatchWaiting.record(System.nanoTime() - waitingStartedAt, TimeUnit.NANOSECONDS)
        }
    }

    private fun callProvider(paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long, retry: Boolean, processingMs: Long): Outcome {
        val remainingMs = deadline - now()
        if (remainingMs <= processingMs) return Outcome(false, "Deadline exceeded before dispatch")
        dispatchBudget.record(remainingMs.toDouble())
        val timeoutMs = minOf(remainingMs, (averageMs * 2.2).toLong().coerceAtLeast(1))
        val request = Request.Builder()
            .url(endpoint.newBuilder()
                .addQueryParameter("serviceName", properties.serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", properties.accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", amount.toString())
                .addQueryParameter("timeout", Duration.ofMillis(timeoutMs).toString())
                .build())
            .post(emptyBody)
            .build()
        val inFlight = current.incrementAndGet()
        peak.accumulateAndGet(inFlight, ::maxOf)
        started.increment()
        if (retry) retries.increment()
        val requestStartedAt = System.nanoTime()
        return try {
            val call = client.newCall(request)
            call.timeout().timeout(remainingMs, TimeUnit.MILLISECONDS)
            call.execute().use(::readOutcome)
        } catch (e: IOException) {
            (e as? ExplicitRetry)?.outcome ?: Outcome(false, "Unknown provider outcome: ${e.javaClass.simpleName}")
        } finally {
            providerDuration.record(System.nanoTime() - requestStartedAt, TimeUnit.NANOSECONDS)
            current.decrementAndGet()
        }
    }

    private fun readOutcome(response: Response): Outcome {
        val raw = response.body?.string()
        val body = try {
            raw?.let { mapper.readValue(it, ExternalSysResponse::class.java) }
        } catch (_: JsonProcessingException) {
            null
        }
        if (response.isSuccessful && body?.result == true) return Outcome(true, body.message)
        val retryable = response.code in retryableStatuses ||
            (response.isSuccessful && body?.result == false && body.message in retryableMessages)
        val delayMs = if (retryable) retryAfter(response.header("Retry-After")) ?: 100L else null
        val reason = if (response.isSuccessful) body?.message else "Provider HTTP ${response.code}: ${body?.message ?: response.message}"
        return Outcome(false, reason, delayMs)
    }

    private fun retryAfter(header: String?): Long? {
        val value = header?.trim() ?: return null
        value.toLongOrNull()?.let { return TimeUnit.SECONDS.toMillis(it.coerceAtLeast(0)) }
        return try {
            (ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().toEpochMilli() - now())
                .coerceAtLeast(0)
        } catch (_: DateTimeParseException) {
            null
        }
    }

    private data class Outcome(val success: Boolean, val reason: String?, val retryDelayMs: Long? = null)

    private class ExplicitRetry(val outcome: Outcome) : IOException()

    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        private const val MAX_ATTEMPTS = 5
        private val retryableMessages = setOf("Temporary error", "Timeout")
        private val retryableStatuses = setOf(408, 429, 500, 502, 503, 504)
        private val emptyBody = ByteArray(0).toRequestBody(null)
        private val mapper = ObjectMapper().registerKotlinModule()
    }
}

fun now() = System.currentTimeMillis()
