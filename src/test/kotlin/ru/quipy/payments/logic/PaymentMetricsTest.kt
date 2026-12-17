package ru.quipy.payments.logic

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

class PaymentMetricsTest {
    private val metrics = SimpleMeterRegistry()

    @Suppress("UNCHECKED_CAST")
    private val events = Mockito.mock(EventSourcingService::class.java) { null }
        as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    private fun adapter(port: Int) = PaymentExternalSystemAdapterImpl(
        PaymentAccountProperties("test", "local", 10, 10, 30, Duration.ofSeconds(1), true),
        events, "127.0.0.1:$port", "local", metrics,
    )

    @Test
    fun `expired and insufficient budgets do not count as provider errors`() = runBlocking {
        val provider = adapter(1)
        val start = now()
        provider.performPaymentAsync(UUID.randomUUID(), 1, start, start - 1)
        provider.performPaymentAsync(UUID.randomUUID(), 1, start, now() + 500)
        provider.performPaymentAsync(UUID.randomUUID(), 1, start, now() + 5000) { false }

        assertEquals(1.0, metrics.counter("payment_deadline_exceeded", "stage", "queue").count())
        assertEquals(2.0, metrics.counter("payment_insufficient_budget").count())
        assertEquals(0.0, metrics.counter("payment_provider_requests").count())
        assertEquals(0.0, metrics.find("payment_provider_errors").counters().sumOf { it.count() })
    }

    @Test
    fun `provider 429 and retry are recorded once each`() = runBlocking {
        val calls = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/external/process") { exchange ->
            val first = calls.incrementAndGet() == 1
            val body = """{"transactionId":"tx","paymentId":"p","result":true}""".toByteArray()
            exchange.sendResponseHeaders(if (first) 429 else 200, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        server.start()
        try {
            adapter(server.address.port).performPaymentAsync(UUID.randomUUID(), 1, now(), now() + 10000) { true }
            assertEquals(2, calls.get())
            assertEquals(1.0, metrics.counter("payment_provider_errors", "reason", "http_429").count())
            assertEquals(1.0, metrics.get("payment_retries").counter().count())
            assertEquals(2L, metrics.get("payment_provider_duration").timer().count())
            for (event in listOf("submission", "processing")) {
                assertEquals(2L, metrics.get("payment_event_recording").tag("event", event).timer().count())
            }
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun `two requests can be in flight on one coroutine thread`() = runBlocking {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val bothReceived = CompletableDeferred<Unit>()
        val calls = AtomicInteger()
        val executor = java.util.concurrent.Executors.newFixedThreadPool(2)
        server.executor = executor
        server.createContext("/external/process") { exchange ->
            if (calls.incrementAndGet() == 2) bothReceived.complete(Unit)
            runBlocking { withTimeout(5000) { bothReceived.await() } }
            val body = """{"transactionId":"tx","paymentId":"p","result":true}""".toByteArray()
            exchange.sendResponseHeaders(200, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        server.start()
        try {
            val provider = adapter(server.address.port)
            withTimeout(4000) {
                repeat(2) {
                    launch {
                        provider.performPaymentAsync(UUID.randomUUID(), 1, now(), now() + 10000) { true }
                    }
                }
            }
            assertEquals(2.0, metrics.get("payment_provider_peak_inflight").gauge().value())
            assertEquals(0.0, metrics.get("payment_provider_inflight").gauge().value())
            assertEquals(0.0, metrics.find("payment_provider_errors").counters().sumOf { it.count() })
        } finally {
            bothReceived.complete(Unit)
            server.stop(0)
            executor.shutdownNow()
        }
    }
}
