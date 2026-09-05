package com.stitch80.historicalloader.config

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.web.reactive.function.client.awaitBody
import java.net.InetSocketAddress

/**
 * Hyperliquid's `candleSnapshot` request spans the whole remaining range and is capped
 * server-side at ~5,000 candles, so the response size is chosen by the venue, not by us.
 * Measured worst case is ~704 KB (BTC 4h). Spring WebClient's default buffer is 256 KB.
 *
 * That mismatch silently killed a backfill: `xyz:XYZ100 4h` (284 KB) failed with
 * `DataBufferLimitException` while `xyz:NVDA 4h` (245 KB) squeaked under the limit — so the
 * failure looked instrument-specific rather than systematic, and would have surfaced partway
 * through the 94-listing Phase 5 backfill.
 *
 * These tests pin the configured ceiling against a local server rather than the live API, so
 * they stay deterministic and do not depend on Hyperliquid's uptime or current history depth.
 */
class WebClientBufferLimitTest {

    /** Comfortably past Spring's 256 KB default and past Hyperliquid's ~704 KB worst case. */
    private val payloadBytes = 900 * 1024

    private lateinit var server: HttpServer
    private lateinit var baseUrl: String

    @BeforeEach
    fun startServer() {
        // A JSON array of one long string — large, and valid for `awaitBody<List<String>>()`.
        val body = """["${"x".repeat(payloadBytes)}"]""".toByteArray()
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/info") { exchange ->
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

    private fun propertiesWith(maxInMemorySizeBytes: Int) = HyperliquidProperties(
        baseUrl = baseUrl,
        maxCandlesPerRequest = 500,
        requestDelayMs = 0,
        maxInMemorySizeBytes = maxInMemorySizeBytes,
    )

    private fun fetch(properties: HyperliquidProperties): List<String> = runBlocking {
        AppConfig().webClient(properties)
            .post().uri("/info").retrieve().awaitBody()
    }

    @Test
    fun `the configured client decodes a response larger than Spring's 256 KB default`() {
        val result = fetch(propertiesWith(HyperliquidProperties.DEFAULT_MAX_IN_MEMORY_SIZE_BYTES))

        assertThat(result).hasSize(1)
        assertThat(result.first()).hasSize(payloadBytes)
    }

    @Test
    fun `the default ceiling clears Hyperliquid's measured worst case with headroom`() {
        // ~704 KB observed for BTC 4h at the 5,000-candle server cap, 2026-09-05.
        assertThat(HyperliquidProperties.DEFAULT_MAX_IN_MEMORY_SIZE_BYTES)
            .describedAs("default buffer must clear the venue's largest possible response")
            .isGreaterThan(704 * 1024)
    }

    @Test
    fun `a 256 KB ceiling still fails - this is the bug the default now prevents`() {
        assertThatThrownBy { fetch(propertiesWith(256 * 1024)) }
            .describedAs("proves the test exercises the real failure, not a trivially passing path")
            .hasMessageContaining("Exceeded limit on max bytes to buffer")
    }
}
