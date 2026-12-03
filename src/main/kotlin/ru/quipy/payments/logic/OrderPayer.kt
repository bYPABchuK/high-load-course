package ru.quipy.payments.logic

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(paymentAccountProperties: List<PaymentAccountProperties>) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val rateLimiter = SlidingWindowRateLimiter(paymentAccountProperties.minOf { it.rateLimitPerSec }.toLong(), Duration.ofSeconds(1))

    private val paymentExecutor = ThreadPoolExecutor(
        16,
        16,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory("payment-submission-executor"),
        CallerBlockingRejectedExecutionHandler()
    )

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        paymentExecutor.submit {
            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

            if (awaitPermit(deadline)) {
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            } else {
                val expiredAt = now()
                val transactionId = UUID.randomUUID()
                paymentESService.update(paymentId) {
                    it.logSubmission(false, transactionId, expiredAt, Duration.ofMillis(expiredAt - createdAt))
                }
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded before dispatch")
                }
            }
        }
        return createdAt
    }

    private fun awaitPermit(deadline: Long): Boolean {
        while (true) {
            val remainingMs = deadline - now()
            if (remainingMs <= 0) return false
            if (rateLimiter.tick()) return now() < deadline
            Thread.sleep(minOf(10L, remainingMs))
        }
    }
}