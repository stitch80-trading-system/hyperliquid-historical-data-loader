package com.stitch80.historicalloader.hyperliquid

import com.fasterxml.jackson.core.JacksonException
import com.stitch80.historicalloader.config.RetryProperties
import kotlinx.coroutines.delay
import kotlinx.coroutines.reactor.awaitSingle
import mu.KotlinLogging
import org.springframework.http.HttpHeaders
import org.springframework.web.reactive.function.client.WebClientResponseException
import reactor.core.publisher.Mono
import java.io.IOException
import java.time.Clock
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeoutException
import kotlin.coroutines.cancellation.CancellationException

/** A REST request that failed for good; the message becomes part of the job's error message. */
class KlineRequestException(message: String, cause: Throwable) : RuntimeException(message, cause)

private val logger = KotlinLogging.logger("com.stitch80.historicalloader.hyperliquid.RequestRetry")

/**
 * Runs [request] until it succeeds, fails in a way that repeating cannot fix, or has been tried
 * `retry.maxAttempts` times.
 *
 * IO errors, timeouts, HTTP 429 and HTTP 5xx are retried. Every other status fails at once.
 *
 * The wait doubles from `retry.initialBackoffMs` up to `retry.maxBackoffMs`, and is never
 * shorter than the server's `Retry-After` or than [minDelayMs], the pacing delay between
 * requests. A `Retry-After` above `retry.maxRetryAfterMs` fails the request instead: a job
 * that resumes much later would append to a topic a newer job may have rewritten.
 */
internal suspend fun <T : Any> withRetry(
    retry: RetryProperties,
    minDelayMs: Long,
    clock: Clock,
    request: () -> Mono<T>,
): T {
    var attempt = 1
    var backoffMs = retry.initialBackoffMs

    while (true) {
        try {
            return request().timeout(Duration.ofMillis(retry.requestTimeoutMs)).awaitSingle()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val status = (e as? WebClientResponseException)?.statusCode?.takeIf { it.isError }?.value()
            val reason = status?.let { "HTTP $it" } ?: e::class.simpleName

            if (attempt >= retry.maxAttempts || !isTransient(e, status)) {
                throw KlineRequestException("$reason after $attempt attempt(s): ${e.message}", e)
            }

            val retryAfter = retryAfter(e, clock)
            if (retryAfter != null && retryAfter > Duration.ofMillis(retry.maxRetryAfterMs)) {
                throw KlineRequestException(
                    "$reason after $attempt attempt(s): server asked for a wait of ${retryAfter.seconds} s, " +
                        "above retry.max-retry-after-ms (${retry.maxRetryAfterMs} ms): ${e.message}",
                    e,
                )
            }

            val waitMs = maxOf(
                minOf(backoffMs, retry.maxBackoffMs),
                retryAfter?.toMillis() ?: 0,
                minDelayMs,
            )
            logger.warn { "Request failed ($reason), attempt $attempt of ${retry.maxAttempts}; retrying in $waitMs ms" }
            delay(waitMs)

            attempt++
            backoffMs = minOf(backoffMs * 2, retry.maxBackoffMs)
        }
    }
}

private fun isTransient(error: Throwable, status: Int?): Boolean = when {
    status != null -> status == 429 || status >= 500
    error is TimeoutException -> true
    // A body that does not parse is an IOException to Jackson, but asking again will not help.
    else -> generateSequence(error) { it.cause }.any { it is IOException && it !is JacksonException }
}

/**
 * `Retry-After` is either a number of seconds or an HTTP date. A [Duration] holds any number of
 * seconds, so a huge value is compared with the cap without overflowing.
 */
private fun retryAfter(error: Throwable, clock: Clock): Duration? {
    val value = (error as? WebClientResponseException)?.headers?.getFirst(HttpHeaders.RETRY_AFTER)?.trim()
        ?: return null

    if (value.isNotEmpty() && value.all { it.isDigit() }) {
        // Digits that do not fit a Long still ask for a wait that is too long.
        return Duration.ofSeconds(value.toLongOrNull() ?: Long.MAX_VALUE)
    }

    return runCatching {
        val until = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant()
        Duration.between(clock.instant(), until)
    }.getOrNull()
}
