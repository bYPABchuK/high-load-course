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
        .readTimeout(Duration.ZERO)
        .build()
    private val dispatched = metrics.counter("payment_provider_requests")
    private val submissionRecording = metrics.timer("payment_submission_recording")
    private val dispatchWaiting = metrics.timer("payment_dispatch_wait")
    private val providerDuration = metrics.timer("payment_provider_duration")
    private val dispatchBudget = metrics.summary("payment_dispatch_budget_ms")
    private val expiredBeforeDispatch = metrics.counter("payment_expired_before_dispatch")
    private val current = AtomicInteger()
    private val peak = AtomicInteger()
    private val averageMs = properties.averageProcessingTime.toMillis().coerceAtLeast(1)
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
        logger.warn("[${properties.accountName}] Submitting payment request for payment $paymentId")
        val transactionId = UUID.randomUUID()
        val submittedAt = now()
        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        submissionRecording.record(Runnable {
            paymentESService.update(paymentId) {
                it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }
        })
        val outcome = dispatchProvider(paymentId, transactionId, amount, deadline, beforeDispatch)
        if (outcome.reason == "Deadline exceeded before dispatch") expiredBeforeDispatch.increment()
        logger.warn("[${properties.accountName}] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${outcome.success}, message: ${outcome.reason}")
        // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
        // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
        paymentESService.update(paymentId) {
            it.logProcessing(outcome.success, now(), transactionId, reason = outcome.reason)
        }
    }

    private val ongoingWindow = NonBlockingOngoingWindow(properties.parallelRequests)

    private fun dispatchProvider(
        paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long,
        beforeDispatch: (() -> Boolean)?,
    ): Outcome {
        val waitingStartedAt = System.nanoTime()
        val latestStart = deadline - averageMs
        while (now() < latestStart) {
            if (ongoingWindow.putIntoWindow() is NonBlockingOngoingWindow.WindowResponse.Success) {
                try {
                    // Managed payments use the same rolling window as admission, after persistence.
                    if (beforeDispatch != null) {
                        val permitted = beforeDispatch()
                        dispatchWaiting.record(System.nanoTime() - waitingStartedAt, TimeUnit.NANOSECONDS)
                        return if (permitted) callProvider(paymentId, transactionId, amount, deadline)
                        else Outcome(false, "Deadline exceeded before dispatch")
                    }
                    while (now() < latestStart) {
                        if (rateLimiter.tick()) {
                            dispatchWaiting.record(System.nanoTime() - waitingStartedAt, TimeUnit.NANOSECONDS)
                            return callProvider(paymentId, transactionId, amount, deadline)
                        }
                        Thread.sleep(minOf(10L, (latestStart - now()).coerceAtLeast(1)))
                    }
                    dispatchWaiting.record(System.nanoTime() - waitingStartedAt, TimeUnit.NANOSECONDS)
                    return Outcome(false, "Deadline exceeded before dispatch")
                } finally {
                    ongoingWindow.releaseWindow()
                }
            }
            Thread.sleep(minOf(10L, (latestStart - now()).coerceAtLeast(1)))
        }
        dispatchWaiting.record(System.nanoTime() - waitingStartedAt, TimeUnit.NANOSECONDS)
        return Outcome(false, "Deadline exceeded before dispatch")
    }

    private fun callProvider(paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long): Outcome {
        val remainingMs = deadline - now()
        if (remainingMs <= averageMs) return Outcome(false, "Deadline exceeded before dispatch")
        dispatchBudget.record(remainingMs.toDouble())
        val request = Request.Builder()
            .url(endpoint.newBuilder()
                .addQueryParameter("serviceName", properties.serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", properties.accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", amount.toString())
                .addQueryParameter("timeout", Duration.ofMillis(remainingMs).toString())
                .build())
            .post(emptyBody)
            .build()
        dispatched.increment()
        val inFlight = current.incrementAndGet()
        peak.accumulateAndGet(inFlight, ::maxOf)
        val requestStartedAt = System.nanoTime()
        return try {
            val call = client.newCall(request)
            call.timeout().timeout(remainingMs, TimeUnit.MILLISECONDS)
            call.execute().use(::readOutcome)
        } catch (e: IOException) {
            Outcome(false, "Unknown provider outcome: ${e.javaClass.simpleName}")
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
        return Outcome(false, body?.message ?: "Provider HTTP ${response.code}")
    }

    private data class Outcome(val success: Boolean, val reason: String?)

    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        private val emptyBody = ByteArray(0).toRequestBody(null)
        private val mapper = ObjectMapper().registerKotlinModule()
    }
}

fun now() = System.currentTimeMillis()
