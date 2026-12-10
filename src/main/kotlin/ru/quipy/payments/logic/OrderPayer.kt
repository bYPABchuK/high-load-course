package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.ArrayDeque
import java.util.PriorityQueue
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
    @Value("\${payment.admission.max-concurrent-payments:128}") maxConcurrentPayments: Int = 128,
    @Value("\${payment.admission.max-queue-size:512}") maxQueueSize: Int = 512,
) {
    init {
        require(paymentAccountProperties.isNotEmpty())
        require(paymentAccountProperties.all {
            it.parallelRequests > 0 && it.rateLimitPerSec > 0 && it.averageProcessingTime.toMillis() > 0
        })
        require(processingReserveFactor.isFinite() && processingReserveFactor >= 1.0)
        require(dispatchReserveMs >= 0 && maxConcurrentPayments > 0 && maxQueueSize > 0)
    }

    private val logger = LoggerFactory.getLogger(javaClass)
    private val parallelism = minOf(maxConcurrentPayments, paymentAccountProperties.minOf { it.parallelRequests })
    private val processingMs = paymentAccountProperties.sumOf { it.averageProcessingTime.toMillis() }
    private val rate = paymentAccountProperties.minOf { it.rateLimitPerSec }
    private val processingReserveMs = ceil(processingMs * processingReserveFactor).toLong()
    private val executor = ThreadPoolExecutor(
        parallelism, parallelism, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(maxQueueSize), NamedThreadFactory("payment"),
    )
    private val lock = Object()
    private val starts = ArrayDeque<Long>()
    // null = awaiting dispatch; otherwise estimated completion (monotonic milliseconds).
    private val outstanding = linkedMapOf<UUID, Long?>()
    private var closed = false
    private var nextRetryAt = 0L
    private val capacity = minOf(rate.toDouble(), parallelism * 1000.0 / processingMs)
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val rejected = metrics.counter("payment_ingress", "outcome", "rejected")

    init {
        metrics.gauge("payment_queue_size", executor) { it.queue.size.toDouble() }
        metrics.gauge("payment_pending_dispatch", outstanding) {
            synchronized(lock) { it.values.count { completion -> completion == null }.toDouble() }
        }
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long = synchronized(lock) {
        val createdAt = now()
        val waitMs = predictedWaitMs(monotonicMs())
        fun retryAfter(): Long {
            val scheduled = maxOf(createdAt + maxOf(1000L, waitMs), nextRetryAt)
            nextRetryAt = scheduled + ceil(1000.0 / capacity).toLong()
            return ceil((scheduled - createdAt) / 1000.0).toLong().coerceAtLeast(1)
        }
        if (closed || deadline - createdAt <= waitMs + processingReserveMs + dispatchReserveMs) {
            rejected.increment()
            throw PaymentRejected(retryAfter())
        }
        check(outstanding.containsKey(paymentId) == false)
        outstanding[paymentId] = null
        try {
            executor.execute {
                try {
                    val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
                    logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline) {
                        awaitDispatch(paymentId, deadline)
                    }
                } catch (e: Exception) {
                    logger.error("Could not record payment {}", paymentId, e)
                } finally {
                    synchronized(lock) {
                        outstanding.remove(paymentId)
                        lock.notifyAll()
                    }
                }
            }
        } catch (_: RejectedExecutionException) {
            outstanding.remove(paymentId)
            rejected.increment()
            throw PaymentRejected(retryAfter())
        }
        accepted.increment()
        createdAt
    }

    private fun awaitDispatch(paymentId: UUID, deadline: Long): Boolean {
        synchronized(lock) {
            while (true) {
                val time = monotonicMs()
                expireStarts(time)
                val hasBudget = deadline - now() > processingReserveMs + dispatchReserveMs
                val first = outstanding.entries.firstOrNull { it.value == null }?.key
                // Subsequent accounts of an already active payment also consume a permit.
                val hasTurn = first == paymentId || outstanding[paymentId] != null
                if (!hasBudget || (hasTurn && starts.size < rate)) {
                    if (hasBudget) starts.addLast(time)
                    outstanding[paymentId] = time + processingMs + dispatchReserveMs
                    lock.notifyAll()
                    return hasBudget
                }
                val rateWaitMs = starts.firstOrNull()?.let { (it + 1000 - time).coerceAtLeast(1) } ?: 10L
                val budgetMs = deadline - now() - processingReserveMs - dispatchReserveMs
                lock.wait(minOf(rateWaitMs, budgetMs).coerceAtLeast(1))
            }
        }
    }

    private fun predictedWaitMs(time: Long): Long {
        expireStarts(time)
        val active = outstanding.values.filterNotNull()
        val slots = PriorityQueue<Long>()
        active.forEach { slots.add(if (it > time) it else time + processingMs + dispatchReserveMs) }
        repeat(parallelism - active.size) { slots.add(time) }
        val window = ArrayDeque(starts)
        var start = time
        repeat(outstanding.values.count { it == null } + 1) {
            start = maxOf(start, slots.remove())
            while (window.isNotEmpty() && start - window.first >= 1000) window.removeFirst()
            if (window.size >= rate) start = maxOf(start, window.first + 1000)
            while (window.isNotEmpty() && start - window.first >= 1000) window.removeFirst()
            window.addLast(start)
            slots.add(start + processingMs + dispatchReserveMs)
        }
        return start - time
    }

    private fun expireStarts(time: Long) {
        while (starts.isNotEmpty() && time - starts.first >= 1000) starts.removeFirst()
    }

    private fun monotonicMs() = TimeUnit.NANOSECONDS.toMillis(System.nanoTime())

    @PreDestroy
    fun close() = synchronized(lock) {
        closed = true
        executor.shutdown()
    }
}
