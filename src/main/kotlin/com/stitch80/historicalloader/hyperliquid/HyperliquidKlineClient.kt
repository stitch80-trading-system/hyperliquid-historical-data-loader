package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.HyperliquidProperties
import com.stitch80.historicalloader.model.KlineData
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import org.springframework.stereotype.Component
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.reactive.function.client.awaitBody

/**
 * Hyperliquid REST API client for fetching historical kline (candlestick) data.
 *
 * Hyperliquid uses a POST-based API at /info endpoint. No authentication is required
 * for market data requests.
 *
 * Handles pagination automatically: each request returns up to ~500 candles,
 * so large date ranges are fetched via sequential paginated calls using
 * startTime/endTime windowing.
 *
 * Sequential pagination is chosen over parallel for two reasons:
 *   1. Preserves chronological ordering for Kafka — no need to sort/reorder
 *   2. Respects Hyperliquid rate limits (20 weight per candleSnapshot, 1200 weight/min)
 *
 * Returns a Kotlin Flow that emits KlineData records in chronological order.
 */
@Component
class HyperliquidKlineClient(
    private val webClient: WebClient,
    private val hyperliquidProperties: HyperliquidProperties,
) {

    companion object {
        private val logger = KotlinLogging.logger {}

        /** Supported kline intervals per Hyperliquid API docs */
        val VALID_INTERVALS = setOf(
            "1m", "3m", "5m", "15m", "30m",
            "1h", "2h", "4h", "8h", "12h",
            "1d", "3d", "1w", "1M",
        )
    }

    /**
     * Fetches historical kline data as a Flow, paginating through the Hyperliquid API.
     *
     * Each emission is a single KlineData record in chronological order.
     * The flow completes when all data for the given time range has been fetched.
     *
     * @param coin  Hyperliquid coin identifier (e.g. "BTC", "ETH", or HIP-3 "xyz:GOLD")
     * @param interval  Kline interval (e.g. "1d", "4h")
     * @param startTime  Start of time range (epoch ms, inclusive)
     * @param endTime  End of time range (epoch ms, inclusive)
     * @param onApiCall  Invoked after each completed API call with the running call count.
     *   The count cannot be a return value because this is a Flow of klines, so a job that
     *   wants to record it (for rate-limit budgeting) has to observe it as it goes.
     * @return Flow of KlineData records, chronologically ordered
     */
    fun fetchKlines(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
        onApiCall: (Long) -> Unit = {},
    ): Flow<KlineData> = flow {
        var cursor = startTime
        var apiCallCount = 0L

        logger.info {
            "Starting kline fetch — coin=$coin, interval=$interval, " +
                "startTime=$startTime, endTime=$endTime"
        }

        while (cursor < endTime) {
            val batch = fetchBatch(coin, interval, cursor, endTime)
            apiCallCount++
            onApiCall(apiCallCount)

            if (batch.isEmpty()) {
                logger.info { "Empty batch received at cursor=$cursor — no more data available" }
                break
            }

            logger.debug {
                "Batch $apiCallCount: fetched ${batch.size} klines " +
                    "(${batch.first().openTime} -> ${batch.last().closeTime})"
            }

            for (kline in batch) {
                emit(kline)
            }

            // Move cursor past the last kline's close time to avoid duplicates
            cursor = batch.last().closeTime + 1

            // If we got fewer records than expected, we've likely reached the end
            if (batch.size < hyperliquidProperties.maxCandlesPerRequest) {
                logger.info { "Received partial batch (${batch.size} < ${hyperliquidProperties.maxCandlesPerRequest}) — data complete" }
                break
            }

            // Delay between calls to respect Hyperliquid rate limits
            // candleSnapshot = 20 weight, limit = 1200/min → ~60 req/min max
            delay(hyperliquidProperties.requestDelayMs)
        }

        logger.info { "Kline fetch complete — $apiCallCount API call(s) made for $coin/$interval" }
    }

    /**
     * Fetches a single batch of candles from the Hyperliquid API.
     *
     * Hyperliquid uses POST /info with JSON body:
     * {
     *   "type": "candleSnapshot",
     *   "req": { "coin": "BTC", "interval": "1h", "startTime": ..., "endTime": ... }
     * }
     */
    private suspend fun fetchBatch(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): List<KlineData> {
        val requestBody = mapOf(
            "type" to "candleSnapshot",
            "req" to mapOf(
                "coin" to coin,
                "interval" to interval,
                "startTime" to startTime,
                "endTime" to endTime,
            ),
        )

        val response: List<Map<String, Any>> = webClient.post()
            .uri("/info")
            .bodyValue(requestBody)
            .retrieve()
            .awaitBody()

        return response.map { KlineData.fromHyperliquidObject(it) }
    }
}
