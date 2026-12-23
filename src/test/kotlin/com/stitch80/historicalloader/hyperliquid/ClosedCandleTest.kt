package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

/**
 * The exchange answers a range that reaches the present with the candle that is still forming.
 * The processing core computes indicators on every record and does not deduplicate, so only
 * candles whose close time has passed may be emitted.
 */
class ClosedCandleTest {

    private val start = 1_700_000_000_000L
    private val candles = longArrayOf(start, start + HOUR_MS, start + 2 * HOUR_MS)

    /** Half way through the third candle. */
    private val now = start + 2 * HOUR_MS + HOUR_MS / 2

    private var requestCount = 0

    /** Every response holds all three candles, so window bounds and dedupe apply as well. */
    private fun fetch(endTime: Long, now: Long = this.now, startTime: Long = start): List<Long> =
        StubKlineServer { _, exchange -> exchange.respond(200, klinesJson(*candles)) }.use { server ->
            val properties = HyperliquidProperties(server.baseUrl, maxCandlesPerWindow = 1, requestDelayMs = 0)
            val client = HyperliquidKlineClient(
                AppConfig().webClient(properties),
                properties,
                Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC),
            )
            val openTimes = runBlocking {
                client.fetchKlines("TEST", "1h", startTime, endTime).toList()
            }.map { it.openTime }
            requestCount = server.requestCount
            openTimes
        }

    @Test
    fun `a range that ends in the past is returned whole`() {
        assertThat(fetch(endTime = start + 3 * HOUR_MS - 1, now = start + 10 * HOUR_MS))
            .containsExactly(*candles.toTypedArray())
    }

    @Test
    fun `a range that ends now drops the forming candle`() {
        assertThat(fetch(endTime = now)).containsExactly(start, start + HOUR_MS)
    }

    @Test
    fun `an end time in the future behaves like now`() {
        assertThat(fetch(endTime = now + 100 * HOUR_MS)).containsExactly(start, start + HOUR_MS)
        assertThat(requestCount).describedAs("no windows are requested beyond now").isEqualTo(3)
    }

    @Test
    fun `a candle counts as closed only once the safety margin has passed`() {
        val secondClose = start + 2 * HOUR_MS - 1

        assertThat(fetch(endTime = now, now = secondClose + 2_000)).containsExactly(start)
        assertThat(fetch(endTime = now, now = secondClose + 2_001)).containsExactly(start, start + HOUR_MS)
    }

    @Test
    fun `a start time in the future requests nothing`() {
        assertThat(fetch(startTime = now + HOUR_MS, endTime = now + 5 * HOUR_MS)).isEmpty()
        assertThat(requestCount).isZero()
    }
}
