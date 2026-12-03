package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.beans.factory.annotation.Value
import ru.quipy.common.utils.NonBlockingOngoingWindow
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.math.ceil

class PaymentRejected(val retryAfter: Long) : RuntimeException()

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    paymentAccountProperties: List<PaymentAccountProperties>,
    metrics: MeterRegistry,
    @Value("\${payment.admission.processing-reserve-factor:2.2}") processingReserveFactor: Double = 2.2,
    @Value("\${payment.admission.dispatch-reserve-ms:100}") private val dispatchReserveMs: Long = 100,
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val parallelism = paymentAccountProperties.minOf { it.parallelRequests }
    private val processingMs = paymentAccountProperties.sumOf { it.averageProcessingTime.toMillis().coerceAtLeast(1) }
    private val rate = paymentAccountProperties.minOf { it.rateLimitPerSec }
    private val processingReserveMs = ceil(processingMs * processingReserveFactor).toLong()
    private val capacity = minOf(rate.toDouble(), parallelism * 1000.0 / processingMs)
    private val executor = ThreadPoolExecutor(
        parallelism, parallelism, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(ceil(capacity).toInt().coerceIn(1, 512)), NamedThreadFactory("payment"),
    )
    private val admissionWindow = NonBlockingOngoingWindow(parallelism + ceil(capacity).toInt().coerceIn(1, 512))
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val rejected = metrics.counter("payment_ingress", "outcome", "rejected")

    init {
        require(processingReserveFactor.isFinite() && processingReserveFactor >= 1.0)
        require(dispatchReserveMs >= 0)
        metrics.gauge("payment_queue_size", executor) { it.queue.size.toDouble() }
    }

    @Synchronized
    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = now()
        if (deadline - createdAt <= processingReserveMs + dispatchReserveMs) {
            rejected.increment()
            throw PaymentRejected(1)
        }
        val admission = admissionWindow.putIntoWindow()
        val ahead = (admission.currentWinSize - if (admission is NonBlockingOngoingWindow.WindowResponse.Success) 1 else 0)
            .coerceAtLeast(0)
        val concurrencyWaitMs = (ahead / parallelism).toLong() * processingReserveMs
        val rateWaitMs = ceil(ahead.toDouble() / rate).toLong() * 1000L
        val waitMs = maxOf(concurrencyWaitMs, rateWaitMs)
        val retryAfter = ceil(maxOf(processingMs.toDouble(), (ahead + 1) * 1000.0 / capacity) / 1000.0)
            .toLong().coerceAtLeast(1)
        if (admission is NonBlockingOngoingWindow.WindowResponse.Fail ||
            deadline - now() <= waitMs + processingReserveMs + dispatchReserveMs) {
            if (admission is NonBlockingOngoingWindow.WindowResponse.Success) admissionWindow.releaseWindow()
            rejected.increment()
            throw PaymentRejected(retryAfter)
        }
        try {
            executor.execute {
                try {
                    val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
                    logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
                } catch (e: Exception) {
                    logger.error("Could not record payment {}", paymentId, e)
                } finally {
                    admissionWindow.releaseWindow()
                }
            }
        } catch (_: RejectedExecutionException) {
            admissionWindow.releaseWindow()
            rejected.increment()
            throw PaymentRejected(retryAfter)
        }
        accepted.increment()
        return createdAt
    }

    @PreDestroy
    fun close() {
        executor.shutdown()
    }
}
