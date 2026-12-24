package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import com.stitch80.historicalloader.config.RetryProperties
import com.sun.net.httpserver.HttpExchange
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * A backfill runs for hours, so one rate-limit response or transient error must not end it.
 * The waits between attempts run on the test scheduler's virtual clock: `currentTime` is their
 * sum and nothing sleeps.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class RequestRetryTest {

    private val start = 1_700_000_000_000L

    private lateinit var server: StubKlineServer

    @AfterEach
    fun stopServer() = server.close()

    private fun serve(handler: (Int, HttpExchange) -> Unit) {
        server = StubKlineServer(handler)
    }

    /** Answers with `failure` for the first [failures] requests and with one candle after that. */
    private fun failFirst(failures: Int, failure: (HttpExchange) -> Unit) = serve { index, exchange ->
        if (index < failures) failure(exchange) else exchange.respond(200, klinesJson(start))
    }

    private suspend fun fetch(
        retry: RetryProperties = RetryProperties(),
        requestDelayMs: Long = 0,
        endTime: Long = start + HOUR_MS - 1,
        maxCandlesPerWindow: Int = 250,
        clock: Clock = Clock.systemUTC(),
    ): List<Long> {
        val properties = HyperliquidProperties(server.baseUrl, maxCandlesPerWindow, requestDelayMs, retry = retry)
        return HyperliquidKlineClient(AppConfig().webClient(properties), properties, clock)
            .fetchKlines("TEST", "1h", start, endTime)
            .toList()
            .map { it.openTime }
    }

    private suspend fun TestScope.fetchFailure(retry: RetryProperties = RetryProperties()): Throwable =
        runCatching { fetch(retry) }.exceptionOrNull() ?: error("the fetch was expected to fail")

    @Test
    fun `server errors are retried with a doubling wait`() = runTest {
        failFirst(3) { it.respond(503) }

        assertThat(fetch()).containsExactly(start)
        assertThat(server.requestCount).isEqualTo(4)
        assertThat(currentTime).isEqualTo(1_000 + 2_000 + 4_000)
    }

    @Test
    fun `the wait is capped`() = runTest {
        failFirst(4) { it.respond(500) }

        fetch(RetryProperties(initialBackoffMs = 1_000, maxBackoffMs = 2_500))

        assertThat(currentTime).isEqualTo(1_000 + 2_000 + 2_500 + 2_500)
    }

    @Test
    fun `a rate limit response is retried after its Retry-After`() = runTest {
        failFirst(1) { it.respond(429, headers = mapOf("Retry-After" to "7")) }

        assertThat(fetch()).containsExactly(start)
        assertThat(currentTime).isEqualTo(7_000)
    }

    @Test
    fun `a retry never follows sooner than the pacing delay`() = runTest {
        failFirst(1) { it.respond(503) }

        fetch(requestDelayMs = 1_500)

        assertThat(currentTime).isEqualTo(1_500)
    }

    @Test
    fun `a dropped connection is retried`() = runTest {
        failFirst(1) { it.close() }

        assertThat(fetch()).containsExactly(start)
        assertThat(server.requestCount).isEqualTo(2)
    }

    @Test
    fun `a request that gets no response times out and is retried`() = runTest {
        // The first exchange is left open, without a response.
        failFirst(1) { }

        assertThat(fetch(RetryProperties(requestTimeoutMs = 1_500))).containsExactly(start)
        assertThat(server.requestCount).isEqualTo(2)
    }

    @Test
    fun `the job fails after the last attempt, naming the status and the attempts`() = runTest {
        serve { _, exchange -> exchange.respond(503) }

        assertThat(fetchFailure(RetryProperties(maxAttempts = 3)))
            .hasMessageContaining("HTTP 503")
            .hasMessageContaining("3 attempt(s)")
        assertThat(server.requestCount).isEqualTo(3)
    }

    @Test
    fun `a client error fails at once`() = runTest {
        serve { _, exchange -> exchange.respond(400) }

        assertThat(fetchFailure())
            .hasMessageContaining("HTTP 400")
            .hasMessageContaining("1 attempt(s)")
        assertThat(server.requestCount).isEqualTo(1)
    }

    @Test
    fun `a retried window is emitted once and the walk continues after it`() = runTest {
        serve { index, exchange ->
            when (index) {
                0 -> exchange.respond(200, klinesJson(start, start + HOUR_MS))
                1 -> exchange.respond(503)
                else -> exchange.respond(200, klinesJson(start + 2 * HOUR_MS, start + 3 * HOUR_MS))
            }
        }
        val calls = mutableListOf<Long>()
        val properties = HyperliquidProperties(server.baseUrl, maxCandlesPerWindow = 2, requestDelayMs = 1_100)

        val openTimes = HyperliquidKlineClient(AppConfig().webClient(properties), properties)
            .fetchKlines("TEST", "1h", start, start + 4 * HOUR_MS - 1) { calls += it }
            .toList()
            .map { it.openTime }

        assertThat(openTimes).containsExactly(start, start + HOUR_MS, start + 2 * HOUR_MS, start + 3 * HOUR_MS)
        assertThat(server.requests[2]).isEqualTo(server.requests[1])
        assertThat(calls).describedAs("one call counted per window").containsExactly(1L, 2L)
        // The pacing delay between the windows, then the pacing delay before the retry.
        assertThat(currentTime).isEqualTo(1_100 + 1_100)
    }

    @Test
    fun `a Retry-After above the cap fails at once, naming the wait`() = runTest {
        serve { _, exchange -> exchange.respond(429, headers = mapOf("Retry-After" to "604800")) }

        assertThat(fetchFailure())
            .hasMessageContaining("HTTP 429")
            .hasMessageContaining("wait of 604800 s")
            .hasMessageContaining("max-retry-after-ms")
        assertThat(server.requestCount).isEqualTo(1)
        assertThat(currentTime).isZero()
    }

    @Test
    fun `a Retry-After too large to express in milliseconds fails the same way`() = runTest {
        serve { _, exchange -> exchange.respond(429, headers = mapOf("Retry-After" to "${Long.MAX_VALUE}")) }

        assertThat(fetchFailure()).hasMessageContaining("wait of ${Long.MAX_VALUE} s")
        assertThat(server.requestCount).isEqualTo(1)
        assertThat(currentTime).isZero()
    }

    @Test
    fun `a Retry-After at the cap is honoured`() = runTest {
        failFirst(1) { it.respond(429, headers = mapOf("Retry-After" to "300")) }

        assertThat(fetch()).containsExactly(start)
        assertThat(currentTime).isEqualTo(300_000)
    }

    @Test
    fun `a Retry-After given as an HTTP date is waited out`() = runTest {
        val now = Instant.parse("2026-01-01T00:00:00Z")
        val until = DateTimeFormatter.RFC_1123_DATE_TIME.format(now.plusSeconds(7).atOffset(ZoneOffset.UTC))
        failFirst(1) { it.respond(429, headers = mapOf("Retry-After" to until)) }

        assertThat(fetch(clock = Clock.fixed(now, ZoneOffset.UTC))).containsExactly(start)
        assertThat(currentTime).isEqualTo(7_000)
    }

    @Test
    fun `a body that does not parse is not asked for again`() = runTest {
        serve { _, exchange -> exchange.respond(200, "not json") }

        fetchFailure()

        assertThat(server.requestCount).isEqualTo(1)
        assertThat(currentTime).isZero()
    }
}
