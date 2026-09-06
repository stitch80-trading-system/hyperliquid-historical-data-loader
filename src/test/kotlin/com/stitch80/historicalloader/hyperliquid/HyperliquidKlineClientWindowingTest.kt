package com.stitch80.historicalloader.hyperliquid

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant

/**
 * `windowsFor` and `intervalMillis` are the pure seam behind `fetchKlines`'s fixed-window
 * walk — no HTTP, no coroutines — so they're tested directly here rather than through the
 * network-backed tests in ApiCallCountTest / FetchKlinesOverlapDedupeTest.
 */
class HyperliquidKlineClientWindowingTest {

    // ---- windowsFor ----

    @Test
    fun `an exact multiple of the window span splits into equal windows`() {
        val windows = HyperliquidKlineClient.windowsFor(startTime = 0L, endTime = 299L, windowSpanMs = 100L)

        assertThat(windows).containsExactly(0L..99L, 100L..199L, 200L..299L)
    }

    @Test
    fun `a non-exact remainder produces a shortened final window`() {
        val windows = HyperliquidKlineClient.windowsFor(startTime = 0L, endTime = 250L, windowSpanMs = 100L)

        assertThat(windows).containsExactly(0L..99L, 100L..199L, 200L..250L)
    }

    @Test
    fun `a range smaller than one window produces a single window clipped to endTime`() {
        val windows = HyperliquidKlineClient.windowsFor(startTime = 10L, endTime = 40L, windowSpanMs = 100L)

        assertThat(windows).containsExactly(10L..40L)
    }

    @Test
    fun `startTime equal to endTime produces one single-instant window`() {
        val windows = HyperliquidKlineClient.windowsFor(startTime = 500L, endTime = 500L, windowSpanMs = 100L)

        assertThat(windows).containsExactly(500L..500L)
    }

    @Test
    fun `endTime before startTime produces no windows`() {
        val windows = HyperliquidKlineClient.windowsFor(startTime = 500L, endTime = 499L, windowSpanMs = 100L)

        assertThat(windows).isEmpty()
    }

    @Test
    fun `windows are adjacent with no gap and no overlap`() {
        val startTime = 1_000L
        val endTime = 10_573L
        val windowSpanMs = 777L

        val windows = HyperliquidKlineClient.windowsFor(startTime, endTime, windowSpanMs)

        assertThat(windows.first().first).isEqualTo(startTime)
        assertThat(windows.last().last).isEqualTo(endTime)
        windows.zipWithNext().forEach { (current, next) ->
            assertThat(next.first)
                .describedAs("window after $current must start exactly one ms after it ends")
                .isEqualTo(current.last + 1)
        }
    }

    @Test
    fun `a multi-year 4h range produces the expected window count`() {
        // 2019-01-01 to 2026-09-06, walked in 500-candle 4h windows -- roughly the real
        // BTC 4h backfill range this fix targets.
        val startTime = Instant.parse("2019-01-01T00:00:00Z").toEpochMilli()
        val endTime = Instant.parse("2026-09-06T00:00:00Z").toEpochMilli()
        val windowSpanMs = 500 * HyperliquidKlineClient.intervalMillis("4h")

        val windows = HyperliquidKlineClient.windowsFor(startTime, endTime, windowSpanMs)

        // floor(D / span) + 1, the exact count the while-loop walk produces.
        val expectedCount = ((endTime - startTime) / windowSpanMs + 1).toInt()
        assertThat(windows).hasSize(expectedCount)
        assertThat(windows.first().first).isEqualTo(startTime)
        assertThat(windows.last().last).isEqualTo(endTime)
    }

    // ---- intervalMillis ----

    @Test
    fun `intervalMillis covers every valid interval`() {
        val expectedMillis = mapOf(
            "1m" to 60_000L,
            "3m" to 3 * 60_000L,
            "5m" to 5 * 60_000L,
            "15m" to 15 * 60_000L,
            "30m" to 30 * 60_000L,
            "1h" to 60 * 60_000L,
            "2h" to 2 * 60 * 60_000L,
            "4h" to 4 * 60 * 60_000L,
            "8h" to 8 * 60 * 60_000L,
            "12h" to 12 * 60 * 60_000L,
            "1d" to 24 * 60 * 60_000L,
            "3d" to 3 * 24 * 60 * 60_000L,
            "1w" to 7 * 24 * 60 * 60_000L,
            "1M" to 30 * 24 * 60 * 60_000L,
        )

        assertThat(expectedMillis.keys)
            .describedAs("test must cover every interval HyperliquidKlineClient supports")
            .isEqualTo(HyperliquidKlineClient.VALID_INTERVALS)

        expectedMillis.forEach { (interval, millis) ->
            assertThat(HyperliquidKlineClient.intervalMillis(interval))
                .describedAs("interval millis for '$interval'")
                .isEqualTo(millis)
        }
    }

    @Test
    fun `an unsupported interval is rejected rather than silently mis-sizing the window`() {
        assertThatThrownBy { HyperliquidKlineClient.intervalMillis("7h") }
            .isInstanceOf(IllegalArgumentException::class.java)
    }
}
