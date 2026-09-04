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
 * Test to discover HIP-3 (builder-deployed) traditional asset markets on Hyperliquid.
 */
class HyperliquidHip3Test {

    private val mapper = jacksonObjectMapper()
    private val client = HttpClient.newHttpClient()

    @Test
    fun `discover HIP-3 deployer dexes`() {
        // Query spotMeta to find deployer info, or try known deployer prefixes
        val knownDeployers = listOf("xyz", "cash", "km", "felix", "ripple")

        for (deployer in knownDeployers) {
            println("\n=== Trying deployer: $deployer ===")
            try {
                val body = mapper.writeValueAsString(mapOf(
                    "type" to "metaAndAssetCtxs",
                    "dex" to deployer,
                ))

                val request = HttpRequest.newBuilder()
                    .uri(URI.create("https://api.hyperliquid.xyz/info"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build()

                val response = client.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200 && response.body().length > 10) {
                    val result: List<Any> = mapper.readValue(response.body())
                    @Suppress("UNCHECKED_CAST")
                    val meta = result[0] as? Map<String, Any>
                    @Suppress("UNCHECKED_CAST")
                    val universe = meta?.get("universe") as? List<Map<String, Any>>
                    if (universe != null && universe.isNotEmpty()) {
                        println("Deployer '$deployer': ${universe.size} markets")
                        universe.forEach { asset ->
                            println("  - ${asset["name"]} (maxLeverage=${asset["maxLeverage"]})")
                        }
                    } else {
                        println("Deployer '$deployer': empty or invalid response")
                    }
                } else {
                    println("Deployer '$deployer': HTTP ${response.statusCode()}")
                    println("  Body: ${response.body().take(200)}")
                }
            } catch (e: Exception) {
                println("Deployer '$deployer': Error - ${e.message}")
            }
        }
    }

    @Test
    fun `fetch HIP-3 candles for known traditional assets`() {
        // Try known HIP-3 coin formats for traditional assets
        val coins = listOf(
            "@1" to "PAXG (gold proxy from main dex)",
            "PAXG" to "PAXG direct",
        )

        for ((coin, desc) in coins) {
            println("\n=== Trying coin: $coin ($desc) ===")
            try {
                val body = mapper.writeValueAsString(mapOf(
                    "type" to "candleSnapshot",
                    "req" to mapOf(
                        "coin" to coin,
                        "interval" to "1d",
                        "startTime" to System.currentTimeMillis() - 30L * 24 * 60 * 60 * 1000,
                        "endTime" to System.currentTimeMillis(),
                    ),
                ))

                val request = HttpRequest.newBuilder()
                    .uri(URI.create("https://api.hyperliquid.xyz/info"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build()

                val response = client.send(request, HttpResponse.BodyHandlers.ofString())
                if (response.statusCode() == 200) {
                    val candles: List<Map<String, Any>> = mapper.readValue(response.body())
                    if (candles.isNotEmpty()) {
                        val first = KlineData.fromHyperliquidObject(candles.first())
                        val last = KlineData.fromHyperliquidObject(candles.last())
                        println("Success! ${candles.size} candles")
                        println("  First: ${first.open} (${java.time.Instant.ofEpochMilli(first.openTime)})")
                        println("  Last:  ${last.close} (${java.time.Instant.ofEpochMilli(last.openTime)})")
                    } else {
                        println("Empty response")
                    }
                } else {
                    println("HTTP ${response.statusCode()}: ${response.body().take(200)}")
                }
            } catch (e: Exception) {
                println("Error: ${e.message}")
            }
        }
    }
}
