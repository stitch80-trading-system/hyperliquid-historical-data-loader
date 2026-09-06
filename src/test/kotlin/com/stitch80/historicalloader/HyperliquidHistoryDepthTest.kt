package com.stitch80.historicalloader

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.stitch80.historicalloader.model.KlineData
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

/**
 * Test to discover historical data depth for key traditional assets on Hyperliquid.
 *
 * A single wide `candleSnapshot` query (as used below) is capped server-side at 5,000 rows
 * and truncated to the most recent window when the true range is larger — it is not a
 * measurement of how far back a coin's history goes. Verified 2026-09-06: a 2019-01-01-to-now
 * query for BTC 4h returns exactly 5,000 rows starting 2024-05-25, silently discarding
 * everything before that date; the same cap applies at any interval, including the 1d queries
 * below. Any coin here that reports exactly 5,000 candles has unknown true depth and must be
 * re-measured with a windowed walk (see `HyperliquidKlineClient.windowsFor` / `fetchKlines`),
 * not a single wide request.
 */
class HyperliquidHistoryDepthTest {

    private val mapper = jacksonObjectMapper()
    private val client = HttpClient.newHttpClient()
    private val dateFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.of("UTC"))

    private fun fetchCandles(coin: String, interval: String, startTime: Long, endTime: Long): List<KlineData> {
        val body = mapper.writeValueAsString(mapOf(
            "type" to "candleSnapshot",
            "req" to mapOf(
                "coin" to coin,
                "interval" to interval,
                "startTime" to startTime,
                "endTime" to endTime,
            ),
        ))

        val request = HttpRequest.newBuilder()
            .uri(URI.create("https://api.hyperliquid.xyz/info"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()

        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        return if (response.statusCode() == 200) {
            val candles: List<Map<String, Any>> = mapper.readValue(response.body())
            candles.map { KlineData.fromHyperliquidObject(it) }
        } else {
            emptyList()
        }
    }

    @Test
    fun `check historical data depth for key instruments`() {
        val instruments = listOf(
            // Indices
            "xyz:SP500", "xyz:XYZ100", "xyz:JP225", "km:US500", "km:USTECH", "km:SMALL2000",
            // Commodities
            "xyz:GOLD", "xyz:SILVER", "xyz:CL", "xyz:NATGAS", "xyz:COPPER",
            // Stocks
            "xyz:AAPL", "xyz:NVDA", "xyz:TSLA", "xyz:MSFT", "xyz:GOOGL", "xyz:META", "xyz:AMZN",
            // Forex
            "xyz:JPY", "xyz:EUR", "xyz:DXY",
            // Other
            "xyz:VIX", "xyz:BRENTOIL",
            // Also test crypto for comparison
            "BTC", "ETH",
        )

        // Query far back (Jan 2020) to find earliest available data
        val farBack = Instant.parse("2020-01-01T00:00:00Z").toEpochMilli()
        val now = System.currentTimeMillis()

        println("=== Historical Data Depth (1d candles) ===")
        println(String.format("%-20s %10s %12s %12s %15s", "Coin", "Candles", "Earliest", "Latest", "Latest Price"))
        println("-".repeat(75))

        for (coin in instruments) {
            try {
                val candles = fetchCandles(coin, "1d", farBack, now)
                if (candles.isNotEmpty()) {
                    val earliest = dateFormat.format(Instant.ofEpochMilli(candles.first().openTime))
                    val latest = dateFormat.format(Instant.ofEpochMilli(candles.last().openTime))
                    val latestPrice = candles.last().close
                    println(String.format("%-20s %10d %12s %12s %15s", coin, candles.size, earliest, latest, latestPrice))
                } else {
                    println(String.format("%-20s %10s", coin, "NO DATA"))
                }
                Thread.sleep(1100) // Respect rate limits
            } catch (e: Exception) {
                println(String.format("%-20s %10s", coin, "ERROR: ${e.message?.take(40)}"))
            }
        }
    }
}
