package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.flow.count
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

/**
 * `fetchKlines` walks a fixed number of windows across the requested range — see
 * `HyperliquidKlineClient`'s KDoc for why it cannot infer completion from a response — so the
 * number of API calls a backfill costs is `windowsFor(...).size`, independent of what any
 * individual window returns, including an empty one in the middle of the range.
 *
 * `JobState.totalApiCalls` existed and was surfaced through `JobResponse`, but nothing ever
 * wrote it — every completed job reported 0 calls regardless of how many pages it fetched.
 *
 * That number is the rate-limit budget. Hyperliquid allows 1200 weight/minute and charges 20
 * per `candleSnapshot`, so ~60 calls/minute; the Phase 5 backfill spans 94 listings. A job
 * telling you it made zero calls is worse than no number at all, because it looks like a
 * measurement.
 *
 * These tests pin the count against a local server, so they do not depend on the venue.
 */
class ApiCallCountTest {

    private lateinit var server: HttpServer
    private lateinit var baseUrl: String
    private val requestsServed = AtomicInteger()

    @BeforeEach
    fun resetCounter() {
        requestsServed.set(0)
    }

    @AfterEach
    fun stopServer() {
        if (::server.isInitialized) server.stop(0)
    }

    /** [bodyForRequest] receives the 0-based index of the request it is answering. */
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
        // 1 candle per window keeps the window math trivial: windowSpanMs == one interval.
        maxCandlesPerWindow = 1,
        requestDelayMs = 0,
    )

    private fun candleJson(openTime: Long, closeTime: Long) =
        """{"t":$openTime,"T":$closeTime,"s":"TEST","i":"1h",""" +
            """"o":"100.0","h":"101.0","l":"99.0","c":"100.5","v":"10.0","n":5}"""

    @Test
    fun `onApiCall reports one call per window, covering the full range regardless of content`() {
        // 1h interval, maxCandlesPerWindow=1 -> windowSpanMs = 1h. 4 full hours -> 4 windows.
        val startTime = 1_700_000_000_000L
        val windowSpanMs = 3_600_000L
        val endTime = startTime + 4 * windowSpanMs - 1

        // Window index 1 (the second one) comes back empty. Under the old cursor-chasing
        // algorithm this would have been read as "range exhausted" and stopped pagination —
        // exactly the defect this rewrite fixes. The walk must continue regardless.
        startServerRespondingWith { index ->
            if (index == 1) {
                "[]"
            } else {
                val openTime = startTime + index * windowSpanMs
                "[${candleJson(openTime, openTime + windowSpanMs - 1)}]"
            }
        }

        val observed = mutableListOf<Long>()
        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = startTime,
                endTime = endTime,
                onApiCall = { observed += it },
            ).toList()
        }

        assertThat(requestsServed.get()).describedAs("one request per window, empty or not").isEqualTo(4)
        assertThat(observed)
            .describedAs("call count must be monotonic and reach every window, including the empty one")
            .containsExactly(1L, 2L, 3L, 4L)
        assertThat(klines).describedAs("3 windows returned a candle, 1 was empty").hasSize(3)
    }

    @Test
    fun `the callback defaults to a no-op so existing callers keep working`() {
        val startTime = 1_700_000_000_000L
        val windowSpanMs = 3_600_000L
        val endTime = startTime + 2 * windowSpanMs - 1

        startServerRespondingWith { index ->
            val openTime = startTime + index * windowSpanMs
            "[${candleJson(openTime, openTime + windowSpanMs - 1)}]"
        }

        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = startTime,
                endTime = endTime,
            ).count()
        }
        assertThat(klines).isEqualTo(2)
    }
}
