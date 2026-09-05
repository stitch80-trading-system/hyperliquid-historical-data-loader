package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.flow.count
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

/**
 * `fetchKlines` paginates internally, so the number of API calls a backfill actually cost is
 * known only inside the flow builder. `JobState.totalApiCalls` existed and was surfaced through
 * `JobResponse`, but nothing ever wrote it — every completed job reported 0 calls regardless of
 * how many pages it fetched.
 *
 * That number is the rate-limit budget. Hyperliquid allows 1200 weight/minute and charges 20 per
 * `candleSnapshot`, so ~60 calls/minute; the Phase 5 backfill spans 94 listings. A job telling you
 * it made zero calls is worse than no number at all, because it looks like a measurement.
 *
 * These tests pin the count against a local server, so they do not depend on the venue.
 */
class ApiCallCountTest {

    private lateinit var server: HttpServer
    private lateinit var baseUrl: String
    private val requestsServed = AtomicInteger()

    /** One candle per response, so N pages require N API calls — the count is unambiguous. */
    private val candlesPerPage = 1
    private val totalPages = 3

    @BeforeEach
    fun startServer() {
        requestsServed.set(0)
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/info") { exchange ->
                val page = requestsServed.getAndIncrement()
                // Serve `totalPages` single-candle pages, then an empty array to end pagination.
                val body = if (page < totalPages) {
                    val openTime = 1_700_000_000_000L + page * 3_600_000L
                    """[{"t":$openTime,"T":${openTime + 3_599_999},"s":"TEST","i":"1h",""" +
                        """"o":"100.0","h":"101.0","l":"99.0","c":"100.5","v":"10.0","n":5}]"""
                } else {
                    "[]"
                }.toByteArray()
                exchange.responseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            start()
        }
        baseUrl = "http://127.0.0.1:${server.address.port}"
    }

    @AfterEach
    fun stopServer() = server.stop(0)

    private fun client() = HyperliquidKlineClient(
        webClient = AppConfig().webClient(properties()),
        hyperliquidProperties = properties(),
    )

    private fun properties() = HyperliquidProperties(
        baseUrl = baseUrl,
        // Must equal the page size. `fetchKlines` stops early when a batch is SMALLER than
        // this ("partial batch means the range is exhausted"), so setting it above the page
        // size would end pagination after the very first page. Matching it makes the loop
        // run to the terminating empty batch, which is how a real backfill ends.
        maxCandlesPerRequest = candlesPerPage,
        requestDelayMs = 0,
    )

    @Test
    fun `onApiCall reports every completed call, including the final empty one`() {
        val observed = mutableListOf<Long>()

        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = 1_700_000_000_000L,
                endTime = 1_700_000_000_000L + 10 * 3_600_000L,
                onApiCall = { observed += it },
            ).count()
        }

        assertThat(klines).describedAs("one candle per page").isEqualTo(totalPages)
        // Three data pages plus the empty page that terminates pagination.
        assertThat(observed)
            .describedAs("count must be monotonic and cover the terminating empty call")
            .containsExactly(1L, 2L, 3L, 4L)
        assertThat(requestsServed.get()).isEqualTo(4)
    }

    @Test
    fun `the callback defaults to a no-op so existing callers keep working`() {
        val klines = runBlocking {
            client().fetchKlines(
                coin = "TEST",
                interval = "1h",
                startTime = 1_700_000_000_000L,
                endTime = 1_700_000_000_000L + 10 * 3_600_000L,
            ).count()
        }
        assertThat(klines).isEqualTo(totalPages)
    }
}
