package com.stitch80.historicalloader

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.stitch80.historicalloader.model.KlineData
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

/**
 * Integration test to verify Hyperliquid API connectivity and response format.
 * Requires internet access.
 */
class HyperliquidApiTest {

    private val mapper = jacksonObjectMapper()
    private val client = HttpClient.newHttpClient()

    @Test
    fun `fetch BTC candles from Hyperliquid`() {
        val body = mapper.writeValueAsString(mapOf(
            "type" to "candleSnapshot",
            "req" to mapOf(
                "coin" to "BTC",
                "interval" to "1d",
                "startTime" to System.currentTimeMillis() - 7 * 24 * 60 * 60 * 1000L,
                "endTime" to System.currentTimeMillis(),
            ),
        ))

        val request = HttpRequest.newBuilder()
            .uri(URI.create("https://api.hyperliquid.xyz/info"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()

        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        println("Status: ${response.statusCode()}")
        println("Response (first 500 chars): ${response.body().take(500)}")

        assert(response.statusCode() == 200) { "Expected 200, got ${response.statusCode()}" }

        val candles: List<Map<String, Any>> = mapper.readValue(response.body())
        println("Candles received: ${candles.size}")

        assert(candles.isNotEmpty()) { "Expected at least 1 candle" }

        // Verify we can parse the response
        val first = candles.first()
        val kline = KlineData.fromHyperliquidObject(first)
        println("First candle: open=${kline.open}, high=${kline.high}, low=${kline.low}, close=${kline.close}, " +
            "volume=${kline.volume}, trades=${kline.numberOfTrades}, openTime=${kline.openTime}")

        assert(kline.openTime > 0) { "openTime should be positive" }
        assert(kline.open.isNotBlank()) { "open price should not be blank" }
    }

    @Test
    fun `fetch available perp markets from Hyperliquid meta`() {
        val body = mapper.writeValueAsString(mapOf("type" to "meta"))

        val request = HttpRequest.newBuilder()
            .uri(URI.create("https://api.hyperliquid.xyz/info"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()

        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        println("Status: ${response.statusCode()}")

        assert(response.statusCode() == 200) { "Expected 200, got ${response.statusCode()}" }

        val meta: Map<String, Any> = mapper.readValue(response.body())
        @Suppress("UNCHECKED_CAST")
        val universe = meta["universe"] as List<Map<String, Any>>
        println("Total perp markets: ${universe.size}")
        println("First 20 coins: ${universe.take(20).map { it["name"] }}")
        println("All coins: ${universe.map { it["name"] }}")
    }
}
