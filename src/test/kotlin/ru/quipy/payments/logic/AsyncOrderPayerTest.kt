package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class AsyncOrderPayerTest {
    @Suppress("UNCHECKED_CAST")
    private val events = Mockito.mock(EventSourcingService::class.java) { null }
        as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Test
    fun `a slow first event write does not block a ready payment or its retry`() {
        val writing = CountDownLatch(1)
        val resumeWrite = CountDownLatch(1)
        @Suppress("UNCHECKED_CAST")
        val slowEvents = Mockito.mock(EventSourcingService::class.java) { call ->
            if (call.method.name == "create" && writing.count > 0) {
                writing.countDown()
                check(resumeWrite.await(10, TimeUnit.SECONDS))
            }
            null
        } as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>
        val metrics = SimpleMeterRegistry()
        val slow = UUID.randomUUID()
        val ready = UUID.randomUUID()
        val starts = Channel<UUID>(3)
        val service = object : PaymentService {
            override suspend fun submitPaymentRequest(
                paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
                beforeDispatch: (suspend () -> Boolean)?,
            ) {
                val permit = requireNotNull(beforeDispatch)
                repeat(if (paymentId == ready) 2 else 1) {
                    check(permit())
                    starts.send(paymentId)
                }
            }
        }
        val account = PaymentAccountProperties("test", "local", 10, 10, 30, Duration.ofSeconds(1), true)
        val payer = OrderPayer(slowEvents, service, listOf(account), metrics,
            maxConcurrentPayments = 2, workerThreads = 2)
        val pending = metrics.get("payment_pending_dispatch").gauge()
        try {
            payer.processPayment(UUID.randomUUID(), 1, slow, now() + 20000)
            assertTrue(writing.await(3, TimeUnit.SECONDS))
            payer.processPayment(UUID.randomUUID(), 1, ready, now() + 20000)
            runBlocking {
                withTimeout(3000) {
                    assertEquals(ready, starts.receive())
                    assertEquals(ready, starts.receive())
                }
            }
            assertEquals(1.0, pending.value())
        } finally {
            resumeWrite.countDown()
            payer.close()
        }
        assertEquals(slow, starts.tryReceive().getOrThrow())
        assertEquals(0.0, pending.value())
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `one thread runs two suspended payments and drains a bounded queue on shutdown`(fast: Boolean) {
        val metrics = SimpleMeterRegistry()
        val starts = Channel<UUID>(3)
        val release = CompletableDeferred<Unit>()
        val service = object : PaymentService {
            override suspend fun submitPaymentRequest(
                paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
                beforeDispatch: (suspend () -> Boolean)?,
            ) {
                check(beforeDispatch!!.invoke())
                starts.send(paymentId)
                release.await()
            }
        }
        val account = PaymentAccountProperties("test", "local", 10, 10, 30, Duration.ofSeconds(1), true)
        val payer = OrderPayer(events, service, listOf(account), metrics,
            maxConcurrentPayments = 2, maxQueueSize = 1, workerThreads = 1, fastPath = fast)
        fun submit(id: UUID) = payer.processPayment(UUID.randomUUID(), 1, id, now() + 10000)
        val ids = List(3) { UUID.randomUUID() }
        try {
            ids.forEach { submit(it) }
            runBlocking {
                withTimeout(3000) {
                    assertEquals(ids[0], starts.receive())
                    assertEquals(ids[1], starts.receive())
                }
            }
            assertEquals(if (fast) 2.0 else 0.0, metrics.get("payment_admission_fast").counter().count())
            assertEquals(1.0, metrics.get("payment_queue_size").gauge().value())
            assertThrows(PaymentRejected::class.java) { submit(UUID.randomUUID()) }
        } finally {
            release.complete(Unit)
            payer.close()
        }
        assertEquals(ids[2], starts.tryReceive().getOrThrow())
        assertEquals(0.0, metrics.get("payment_pending_dispatch").gauge().value())
        assertThrows(PaymentRejected::class.java) { submit(UUID.randomUUID()) }
    }
}
