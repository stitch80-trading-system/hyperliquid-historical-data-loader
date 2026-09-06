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
 * Windows in the fixed-window walk are adjacent, but Hyperliquid's boundary handling is
 * inclusive — a window sized for N candles has been observed returning N+1 rows. Two
 * back-to-back window requests can therefore both return the candle that sits on their shared
 * boundary. `fetchKlines` must emit that candle once, not twice.
 *
 * This exercises the real emit path (the Flow returned by `fetchKlines`) against a local
 * stub server rather than extracting the dedupe into a separate helper, since the path is
 * fully testable this way — same approach as `ApiCallCountTest`.
 */
class FetchKlinesOverlapDedupeTest {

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
    fun `a candle repeated across adjacent window responses is emitted only once`() {
        // 1h interval, maxCandlesPerWindow=1 -> windowSpanMs = 1h, 3 full-hour windows.
        val startTime = 1_700_000_000_000L
        val windowSpanMs = 3_600_000L
        val totalWindows = 3
        val endTime = startTime + totalWindows * windowSpanMs - 1

        // Every response except the last also includes the candle that opens the *next*
        // window — simulating the observed "N-candle window returns N+1 rows" boundary
        // overrun. That repeated candle must not be double-counted when the next window's
        // own (correctly bounded) response includes it again.
        startServerRespondingWith { index ->
            val windowStart = startTime + index * windowSpanMs
            val ownCandle = candleJson(windowStart, windowStart + windowSpanMs - 1)
            if (index < totalWindows - 1) {
                val overlapOpenTime = windowStart + windowSpanMs
                val overlapCandle = candleJson(overlapOpenTime, overlapOpenTime + windowSpanMs - 1)
                "[$ownCandle, $overlapCandle]"
            } else {
                "[$ownCandle]"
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

        assertThat(requestsServed.get()).describedAs("still one request per window").isEqualTo(totalWindows)
        assertThat(openTimes).describedAs("no duplicate openTimes").doesNotHaveDuplicates()
        assertThat(openTimes).describedAs("chronological order preserved").isSorted()
        assertThat(openTimes).containsExactly(
            startTime,
            startTime + windowSpanMs,
            startTime + 2 * windowSpanMs,
        )
    }
}
