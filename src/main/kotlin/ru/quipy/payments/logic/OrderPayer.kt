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
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.Executors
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
    @Value("\${payment.admission.max-concurrent-payments:12800}") maxConcurrentPayments: Int = 12_800,
    @Value("\${payment.admission.max-queue-size:512}") private val maxQueueSize: Int = 512,
    @Value("\${payment.admission.worker-threads:16}") workerThreads: Int = 16,
    @Value("\${payment.admission.fast-path:true}") private val fastPath: Boolean = true,
) {
    init {
        require(paymentAccountProperties.isNotEmpty())
        require(paymentAccountProperties.all {
            it.parallelRequests > 0 && it.rateLimitPerSec > 0 && it.averageProcessingTime.toMillis() > 0
        })
        require(processingReserveFactor.isFinite() && processingReserveFactor >= 1.0)
        require(dispatchReserveMs >= 0 && maxConcurrentPayments > 0 && maxQueueSize > 0 && workerThreads > 0)
    }

    private val logger = LoggerFactory.getLogger(javaClass)
    private val parallelism = minOf(maxConcurrentPayments, paymentAccountProperties.minOf { it.parallelRequests })
    private val processingMs = paymentAccountProperties.sumOf { it.averageProcessingTime.toMillis() }
    private val rate = paymentAccountProperties.minOf { it.rateLimitPerSec }
    private val processingReserveMs = ceil(processingMs * processingReserveFactor).toLong()

    private val workers = Executors.newFixedThreadPool(workerThreads, NamedThreadFactory("payment"))
        as java.util.concurrent.ThreadPoolExecutor
    private val dispatcher = workers
        .asCoroutineDispatcher()
    private val job = SupervisorJob()
    private val scope = CoroutineScope(job + dispatcher)
    private data class Payment(
        val id: UUID, val orderId: UUID, val amount: Int, val createdAt: Long, val deadline: Long,
        val turn: CompletableDeferred<Unit> = CompletableDeferred(),
        val enqueuedAt: Long = System.nanoTime(),
    )
    private val waiting = ArrayDeque<Payment>()
    private val turns = linkedMapOf<UUID, CompletableDeferred<Unit>>()
    private val lock = Any()
    private val starts = ArrayDeque<Long>()
    // null = awaiting dispatch; otherwise estimated completion (monotonic milliseconds).
    private val outstanding = linkedMapOf<UUID, Long?>()
    // Number of null entries in outstanding, including waiting and DB preparation.
    private var pendingDispatch = 0
    private var closed = false
    private var nextRetryAt = 0L
    private val capacity = minOf(rate.toDouble(), parallelism * 1000.0 / processingMs)
    private val queueWait = metrics.paymentTimer("payment_queue_wait")
    private val calculation = metrics.paymentTimer("payment_admission_calculation")
    private val fast = metrics.counter("payment_admission_fast")
    private val hold = metrics.paymentTimer("payment_lock_hold")
    private val dispatch = metrics.paymentTimer("payment_dispatch_gate")
    private val peakStarts = java.util.concurrent.atomic.AtomicInteger()
    private val lockWait = metrics.paymentTimer("payment_lock_wait")
    private val creation = metrics.paymentTimer("payment_event_recording", "event", "creation")
    private val ingressBudget = metrics.summary("payment_ingress_budget_ms")
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val rejected = metrics.counter("payment_ingress", "outcome", "rejected")

    init {
        metrics.gauge("payment_window_peak", peakStarts)
        metrics.gauge("payment_workers_active", workers) { it.activeCount.toDouble() }
        metrics.gauge("payment_queue_capacity", this) { it.maxQueueSize.toDouble() }
        metrics.gauge("payment_concurrency_limit", this) { it.parallelism.toDouble() }
        metrics.gauge("payment_worker_threads", this) { workerThreads.toDouble() }
        metrics.gauge("payment_queue_size", waiting) { synchronized(lock) { it.size.toDouble() } }
        metrics.gauge("payment_pending_dispatch", this) {
            synchronized(lock) { pendingDispatch.toDouble() }
        }
    }


    private inline fun <T> withPaymentLock(block: () -> T): T {
        val start = System.nanoTime()
        return synchronized(lock) {
            lockWait.record(System.nanoTime() - start, TimeUnit.NANOSECONDS)
            hold.measure { block() }
        }
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long = withPaymentLock {
        val createdAt = now()
        ingressBudget.record((deadline - createdAt).toDouble())
        val waitMs = calculation.measure { predictedWaitMs(monotonicMs()) }
        fun retryAfter(): Long {
            val scheduled = maxOf(createdAt + maxOf(1000L, waitMs), nextRetryAt)
            nextRetryAt = scheduled + ceil(1000.0 / capacity).toLong()
            return ceil((scheduled - createdAt) / 1000.0).toLong().coerceAtLeast(1)
        }
        if (closed || waiting.size >= maxQueueSize || deadline - createdAt <= waitMs + processingReserveMs + dispatchReserveMs) {
            rejected.increment()
            throw PaymentRejected(retryAfter())
        }
        check(outstanding.containsKey(paymentId) == false)
        outstanding[paymentId] = null
        pendingDispatch++
        val payment = Payment(paymentId, orderId, amount, createdAt, deadline)
        if (outstanding.size <= parallelism) {
            scope.launch { runPayments(payment) }
        } else {
            waiting.addLast(payment)
        }
        accepted.increment()
        createdAt
    }

    private suspend fun runPayments(first: Payment) {
        var next: Payment? = first
        while (next != null) {
            val payment = next
            val id = payment.id
            try {
                queueWait.record(System.nanoTime() - payment.enqueuedAt, TimeUnit.NANOSECONDS)
                creation.measure {
                    paymentESService.create { it.create(id, payment.orderId, payment.amount) }
                }
                paymentService.submitPaymentRequest(id, payment.amount, payment.createdAt, payment.deadline) {
                    dispatch.measure { awaitDispatch(payment) }
                }
            } catch (e: Exception) {
                currentCoroutineContext().ensureActive()
                logger.error("Could not record payment {}", id, e)
            } finally {
                next = withPaymentLock {
                    if (outstanding.remove(id) == null) pendingDispatch--
                    releaseTurn(id)
                    waiting.pollFirst()
                }
            }
        }
    }

    private fun releaseTurn(id: UUID) {
        if (turns.remove(id) != null) turns.values.firstOrNull()?.complete(Unit)
    }

    private suspend fun awaitDispatch(payment: Payment): Boolean {
        val paymentId = payment.id
        val latest = payment.deadline - processingReserveMs - dispatchReserveMs
        if (!payment.turn.isCompleted) {
            withPaymentLock {
                if (turns.isEmpty()) payment.turn.complete(Unit)
                turns[paymentId] = payment.turn
            }
            if (withTimeoutOrNull(latest - now()) { payment.turn.await() } == null) {
                withPaymentLock { releaseTurn(paymentId) }
                return false
            }
        }
        while (true) {
            val waitMs = withPaymentLock {
                val time = monotonicMs()
                expireStarts(time)
                val budgetMs = latest - now()
                if (budgetMs <= 0 || starts.size < rate) {
                    if (budgetMs > 0) {
                        starts.addLast(time)
                        peakStarts.accumulateAndGet(starts.size, ::maxOf)
                    }
                    if (outstanding.put(paymentId, time + processingMs + dispatchReserveMs) == null) {
                        pendingDispatch--
                    }
                    releaseTurn(paymentId)
                    return budgetMs > 0
                }
                minOf(budgetMs, (starts.first() + 1000 - time).coerceAtLeast(1))
            }
            delay(waitMs)
        }
    }

    private fun predictedWaitMs(time: Long): Long {
        expireStarts(time)
        if (fastPath && outstanding.size < parallelism && pendingDispatch < rate - starts.size) {
            fast.increment()
            return 0L
        }
        val active = outstanding.values.filterNotNull()
        val slots = PriorityQueue<Long>()
        active.forEach { slots.add(if (it > time) it else time + processingMs + dispatchReserveMs) }
        repeat(parallelism - active.size) { slots.add(time) }
        val window = ArrayDeque(starts)
        var start = time
        repeat(pendingDispatch + 1) {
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
    fun close() {
        synchronized(lock) {
            closed = true
            job.complete()
        }
        runBlocking { job.join() }
        dispatcher.close()
    }
}
