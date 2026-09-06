package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

/**
 * Regression coverage for the "right-anchored capped response" defect: Hyperliquid sometimes
 * ignores the requested window bounds entirely and answers with the most recent ~5000
 * candles instead, regardless of which (older) window was actually asked for.
 *
 * Observed for real on ARB 4h: an early window in the walk got answered with a block anchored
 * at "now", the old monotonic high-water mark (`lastEmittedOpenTime`) jumped to that block's
 * open times, and every subsequent, correctly-answered, older window was then discarded as
 * already-seen — silently truncating the backfill to 5001 rows starting 2024-05-25 (the
 * response cap) even though ARB's true history starts 2023-03-23 and its own log showed all 16
 * windows fetched.
 *
 * The fix bounds each batch by the window that was actually requested *before* the high-water
 * check runs (`kline.openTime < window.first || kline.openTime > window.last` is dropped), so
 * an out-of-window response can no longer poison the mark for later windows. The high-water
 * check itself remains only to absorb the inclusive-boundary overlap covered by
 * `FetchKlinesOverlapDedupeTest`.
 *
 * These tests exercise the real `fetchKlines` Flow against a local HTTP stub, same as
 * `FetchKlinesOverlapDedupeTest` / `ApiCallCountTest`, rather than extracting the filter into a
 * separately-testable helper.
 */
class FetchKlinesWindowBoundsRegressionTest {

    private lateinit var server: HttpServer
    private lateinit var baseUrl: String
    private val requestsServed = AtomicInteger()

    @AfterEach
    fun stopServer() {
        if (::server.isInitialized) server.stop(0)
    }

    private fun startServerRespondingWith(bodyForRequest: (requestIndex: Int) -> String) {
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/info") { exchange ->
                val body = bodyForRequest(requestsServed.getAndIncrement()).toByteArray()
                exchange.responseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            start()
        }
        baseUrl = "http://127.0.0.1:${server.address.port}"
    }

    private fun client() = HyperliquidKlineClient(
        webClient = AppConfig().webClient(properties()),
        hyperliquidProperties = properties(),
    )

    private fun properties() = HyperliquidProperties(
        baseUrl = baseUrl,
        maxCandlesPerWindow = 1,
        requestDelayMs = 0,
    )

    private fun candleJson(openTime: Long, closeTime: Long) =
        """{"t":$openTime,"T":$closeTime,"s":"TEST","i":"1h",""" +
            """"o":"100.0","h":"101.0","l":"99.0","c":"100.5","v":"10.0","n":5}"""

    @Test
    fun `a right-anchored capped response on the first window does not truncate later windows`() {
        // 1h interval, maxCandlesPerWindow=1 -> windowSpanMs = 1h, 5 full-hour windows.
        val startTime = 1_700_000_000_000L
        val windowSpanMs = 3_600_000L
        val totalWindows = 5
        val endTime = startTime + totalWindows * windowSpanMs - 1

        // Window 0 is asked for [startTime, startTime + windowSpanMs - 1] but — simulating the
        // real defect — the server ignores that entirely and answers with the two candles from
        // the *newest* end of the overall range instead, exactly the shape a "give me the most
        // recent ~5000 candles" response takes. This block sits entirely outside window 0's own
        // bounds. Windows 1-4 answer correctly, each with its own single candle.
        startServerRespondingWith { index ->
            if (index == 0) {
                val laneOpenTime3 = startTime + 3 * windowSpanMs
                val laneOpenTime4 = startTime + 4 * windowSpanMs
                val c3 = candleJson(laneOpenTime3, laneOpenTime3 + windowSpanMs - 1)
                val c4 = candleJson(laneOpenTime4, laneOpenTime4 + windowSpanMs - 1)
                "[$c3, $c4]"
            } else {
                val windowStart = startTime + index * windowSpanMs
                "[${candleJson(windowStart, windowStart + windowSpanMs - 1)}]"
            }
        }

        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = startTime,
                endTime = endTime,
            ).toList()
        }

        val openTimes = klines.map { it.openTime }

        assertThat(requestsServed.get())
            .describedAs("still one request per window despite the anomaly")
            .isEqualTo(totalWindows)

        // The regression: under the old high-water-mark-only code, window 0's anomalous
        // candles (anchored at the newest end of the range) advance the mark past everything
        // windows 1-4 legitimately return, so those windows get silently discarded as
        // "already seen". Only windows 1-4 contribute an in-range candle each here — window 0's
        // whole response falls outside its own window, so it contributes none — 4 candles
        // total, not truncated down to window 0's 2-candle anomalous block.
        assertThat(openTimes)
            .describedAs("later windows must survive window 0's anomalous, out-of-window response")
            .containsExactly(
                startTime + windowSpanMs,
                startTime + 2 * windowSpanMs,
                startTime + 3 * windowSpanMs,
                startTime + 4 * windowSpanMs,
            )
        assertThat(openTimes)
            .describedAs("total emitted count matches the sum of each window's in-range candles (0+1+1+1+1)")
            .hasSize(4)
        assertThat(openTimes).describedAs("no duplicate openTimes").doesNotHaveDuplicates()
        assertThat(openTimes).describedAs("strictly increasing across the whole walk").isSorted()
    }

    @Test
    fun `a response anchored entirely beyond the requested range is dropped, not emitted`() {
        // 1h interval, maxCandlesPerWindow=1 -> windowSpanMs = 1h, 3 full-hour windows.
        val startTime = 1_700_000_000_000L
        val windowSpanMs = 3_600_000L
        val totalWindows = 3
        val endTime = startTime + totalWindows * windowSpanMs - 1

        // Window 0's response is anchored far beyond endTime altogether — not just outside
        // window 0, outside the whole requested [startTime, endTime] range — the way "the most
        // recent ~5000 candles" would look for a backfill whose target range is far in the past
        // relative to "now". It must never be emitted, regardless of which window it arrives on.
        val beyondRangeOpenTime = endTime + 50 * windowSpanMs

        startServerRespondingWith { index ->
            if (index == 0) {
                "[${candleJson(beyondRangeOpenTime, beyondRangeOpenTime + windowSpanMs - 1)}]"
            } else {
                val windowStart = startTime + index * windowSpanMs
                "[${candleJson(windowStart, windowStart + windowSpanMs - 1)}]"
            }
        }

        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = startTime,
                endTime = endTime,
            ).toList()
        }

        val openTimes = klines.map { it.openTime }

        val outOfOverallRange = openTimes.filter { it < startTime || it > endTime }
        assertThat(outOfOverallRange)
            .describedAs("no emitted kline may fall outside the requested [startTime, endTime] range")
            .isEmpty()
        assertThat(openTimes)
            .describedAs("the beyond-range candle itself must never surface")
            .doesNotContain(beyondRangeOpenTime)
        assertThat(openTimes)
            .describedAs("windows 1-2 still contribute their own candle")
            .containsExactly(startTime + windowSpanMs, startTime + 2 * windowSpanMs)
        assertThat(openTimes).describedAs("strictly increasing").isSorted()
    }
}
