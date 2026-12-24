package com.stitch80.historicalloader.hyperliquid

import com.stitch80.historicalloader.config.HyperliquidProperties
import com.stitch80.historicalloader.model.KlineData
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import org.springframework.stereotype.Component
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.reactive.function.client.bodyToMono
import java.time.Clock
import java.time.Instant

/**
 * Hyperliquid REST API client for fetching historical kline (candlestick) data.
 *
 * Hyperliquid uses a POST-based API at /info endpoint. No authentication is required
 * for market data requests.
 *
 * Fetches by walking the requested range in fixed-size time windows rather than chasing a
 * cursor and inferring completion from the response. That inference is unsafe against this
 * API: verified against the live endpoint on 2026-09-06, a wide, unbounded window
 * (2019-01-01 to now) for BTC 4h returns exactly 5,000 rows starting 2024-05-25 — the
 * server's response cap, not the start of history, silently discarding everything before
 * it — and a modest, in-range window can legitimately come back empty for reasons that don't
 * correlate with range size, start date, or subdivision (a 140-day BTC 4h window from
 * 2023-01-01 returns 0 rows immediately after an adjacent 135-day window returns 809; a
 * 500-candle window is empty from 2024-01-01 but works from 2023-01-01, 2025-01-01 and
 * 2026-01-01, and stays empty when subdivided to 60 candles). No coherent rule for "this
 * response means history is exhausted" could be derived, so the walk never tries to infer
 * one — it always covers the entire requested range window-by-window and treats the caller's
 * start/end times as the only source of truth for when to stop.
 *
 * Windows are adjacent and the API's boundary handling is inclusive (a window sized for N
 * candles has been observed returning N+1 rows), so responses can overlap by a candle or
 * two; klines are deduplicated on the way out by open time.
 *
 * Sequential fetching is chosen over parallel for two reasons:
 *   1. Preserves chronological ordering for Kafka — no need to sort/reorder
 *   2. Respects Hyperliquid rate limits (20 weight per candleSnapshot, 1200 weight/min)
 *
 * Only closed candles are emitted. The exchange also returns the candle that is still forming,
 * which the processing core would treat as final.
 *
 * Returns a Kotlin Flow that emits KlineData records in chronological order.
 */
@Component
class HyperliquidKlineClient(
    private val webClient: WebClient,
    private val hyperliquidProperties: HyperliquidProperties,
    private val clock: Clock = Clock.systemUTC(),
) {

    companion object {
        private val logger = KotlinLogging.logger {}

        /** Supported kline intervals per Hyperliquid API docs */
        val VALID_INTERVALS = setOf(
            "1m", "3m", "5m", "15m", "30m",
            "1h", "2h", "4h", "8h", "12h",
            "1d", "3d", "1w", "1M",
        )

        /** How many empty windows in a row trigger a visibility WARN (see [fetchKlines]). */
        private const val CONSECUTIVE_EMPTY_WINDOW_WARN_THRESHOLD = 10

        /**
         * Milliseconds spanned by one candle of `interval`.
         *
         * Used only to size request windows (see [windowsFor]'s `windowSpanMs`), never to
         * interpret returned timestamps, so the "1M" approximation (treated as a fixed 30
         * days — Hyperliquid months aren't calendar months here) is harmless: the walk and
         * the openTime dedupe in [fetchKlines] are correct for any positive window size.
         *
         * Covers every interval in [VALID_INTERVALS].
         */
        fun intervalMillis(interval: String): Long = when (interval) {
            "1m" -> 60_000L
            "3m" -> 3 * 60_000L
            "5m" -> 5 * 60_000L
            "15m" -> 15 * 60_000L
            "30m" -> 30 * 60_000L
            "1h" -> 60 * 60_000L
            "2h" -> 2 * 60 * 60_000L
            "4h" -> 4 * 60 * 60_000L
            "8h" -> 8 * 60 * 60_000L
            "12h" -> 12 * 60 * 60_000L
            "1d" -> 24 * 60 * 60_000L
            "3d" -> 3 * 24 * 60 * 60_000L
            "1w" -> 7 * 24 * 60 * 60_000L
            "1M" -> 30 * 24 * 60 * 60_000L
            else -> throw IllegalArgumentException(
                "Unsupported interval '$interval'. Valid intervals: $VALID_INTERVALS"
            )
        }

        /**
         * Splits `[startTime, endTime]` (both inclusive, epoch ms) into consecutive windows of
         * at most `windowSpanMs` each, covering the whole range with no gap and no overlap.
         *
         * Returns an empty list when `endTime < startTime`. The final window is shortened to
         * end exactly at `endTime` when the range isn't an exact multiple of `windowSpanMs`.
         */
        fun windowsFor(startTime: Long, endTime: Long, windowSpanMs: Long): List<LongRange> {
            require(windowSpanMs > 0) { "windowSpanMs must be positive, was $windowSpanMs" }
            if (endTime < startTime) return emptyList()

            val windows = mutableListOf<LongRange>()
            var windowStart = startTime
            while (windowStart <= endTime) {
                val windowEnd = minOf(windowStart + windowSpanMs - 1, endTime)
                windows += windowStart..windowEnd
                windowStart += windowSpanMs
            }
            return windows
        }
    }

    /**
     * Fetches historical kline data as a Flow, walking `[startTime, endTime]` in fixed-size
     * windows sized by `hyperliquidProperties.maxCandlesPerWindow` and emitting every kline in
     * chronological order.
     *
     * Every window is requested, in order, whatever the previous one returned — including
     * empty — because neither an empty nor a short batch reliably means the range is
     * exhausted (see the class KDoc). The flow completes once every window up to `endTime`
     * has been requested; it never exits early. Overlap between adjacent windows is resolved
     * by keeping only strictly increasing open times.
     *
     * A candle is emitted only if it closed before the fetch started, and no window is requested
     * past that moment, so an `endTime` in the future behaves like "now".
     *
     * A long run of consecutive empty windows is logged as a WARN (not aborted — an early
     * `startTime` legitimately predates a coin's listing), but every window's row count is
     * logged regardless, so a gap is always visible rather than inferred.
     *
     * @param coin  Hyperliquid coin identifier (e.g. "BTC", "ETH", or HIP-3 "xyz:GOLD")
     * @param interval  Kline interval (e.g. "1d", "4h")
     * @param startTime  Start of time range (epoch ms, inclusive)
     * @param endTime  End of time range (epoch ms, inclusive)
     * @param onApiCall  Invoked after each completed API call with the running call count.
     *   The count cannot be a return value because this is a Flow of klines, so a job that
     *   wants to record it (for rate-limit budgeting) has to observe it as it goes.
     * @return Flow of KlineData records, chronologically ordered and deduplicated by openTime
     */
    fun fetchKlines(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
        onApiCall: (Long) -> Unit = {},
    ): Flow<KlineData> = flow {
        var apiCallCount = 0L
        var lastEmittedOpenTime = Long.MIN_VALUE
        var consecutiveEmptyWindows = 0

        val windowSpanMs = hyperliquidProperties.maxCandlesPerWindow * intervalMillis(interval)
        // Read once, before any request: a candle that closed by now is complete in every later
        // response, and one cutoff for all windows cannot leave a gap between them.
        val now = clock.millis()
        // The margin covers a host clock running ahead of the exchange's.
        val closedBefore = now - hyperliquidProperties.closedCandleMarginMs
        val windows = windowsFor(startTime, minOf(endTime, now), windowSpanMs)

        logger.info {
            "Starting kline fetch — coin=$coin, interval=$interval, startTime=$startTime, " +
                "endTime=$endTime, windowSpanMs=$windowSpanMs, windows=${windows.size}"
        }

        for ((index, window) in windows.withIndex()) {
            val batch = fetchBatch(coin, interval, window.first, window.last)
            apiCallCount++
            onApiCall(apiCallCount)

            logger.info {
                "Window $index [${Instant.ofEpochMilli(window.first)} -> " +
                    "${Instant.ofEpochMilli(window.last)}]: ${batch.size} candle(s)"
            }

            if (batch.isEmpty()) {
                consecutiveEmptyWindows++
                if (consecutiveEmptyWindows == CONSECUTIVE_EMPTY_WINDOW_WARN_THRESHOLD) {
                    logger.warn {
                        "$coin/$interval: $consecutiveEmptyWindows consecutive empty windows " +
                            "covering ${Instant.ofEpochMilli(startTime)} -> " +
                            "${Instant.ofEpochMilli(window.last)} — could be a pre-listing gap " +
                            "or another silent-empty stretch; continuing the walk regardless"
                    }
                }
            } else {
                consecutiveEmptyWindows = 0
            }

            // Emit only what falls inside the window actually requested.
            //
            // A monotonic high-water mark is NOT safe here. This API sometimes ignores the
            // requested bounds and answers with the most recent ~5000 candles instead. Since
            // windows are walked oldest-first, one such response advances a high-water mark to
            // "now" and every later window is then discarded as already-seen — which silently
            // truncated ARB 4h to 5001 rows starting at the cap boundary while its own log
            // showed all 16 windows fetched.
            //
            // Windows are disjoint, so bounding each batch by its own window both drops those
            // out-of-range responses and makes cross-window duplicates impossible. The
            // secondary high-water check still absorbs the inclusive-boundary overlap where a
            // window returns its final candle plus the next window's first.
            for (kline in batch) {
                if (kline.openTime < window.first || kline.openTime > window.last) continue
                if (kline.closeTime >= closedBefore) continue
                if (kline.openTime > lastEmittedOpenTime) {
                    emit(kline)
                    lastEmittedOpenTime = kline.openTime
                }
            }

            if (index < windows.lastIndex) {
                // Delay between calls to respect Hyperliquid rate limits
                // candleSnapshot = 20 weight, limit = 1200/min → ~60 req/min max
                delay(hyperliquidProperties.requestDelayMs)
            }
        }

        logger.info { "Kline fetch complete — $apiCallCount API call(s) made for $coin/$interval" }
    }

    /**
     * Fetches a single window of candles from the Hyperliquid API, retrying transient
     * failures (see [withRetry]).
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

        val response = withRetry(hyperliquidProperties.retry, hyperliquidProperties.requestDelayMs, clock) {
            webClient.post()
                .uri("/info")
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono<List<Map<String, Any>>>()
        }

        return response.map { KlineData.fromHyperliquidObject(it) }
    }
}
