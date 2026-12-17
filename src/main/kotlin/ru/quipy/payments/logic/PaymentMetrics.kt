package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import java.time.Duration
import java.util.concurrent.TimeUnit

internal fun MeterRegistry.paymentTimer(name: String, vararg tags: String): Timer =
    Timer.builder(name)
        .tags(*tags)
        .publishPercentileHistogram()
        .minimumExpectedValue(Duration.ofNanos(100))
        .maximumExpectedValue(Duration.ofSeconds(60))
        .serviceLevelObjectives(*((15L..30L).map { Duration.ofSeconds(it) }.toTypedArray()))
        .register(this)

internal inline fun <T> Timer.measure(block: () -> T): T {
    val start = System.nanoTime()
    try {
        return block()
    } finally {
        record(System.nanoTime() - start, TimeUnit.NANOSECONDS)
    }
}
