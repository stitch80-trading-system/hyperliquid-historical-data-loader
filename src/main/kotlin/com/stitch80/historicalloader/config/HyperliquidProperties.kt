package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "hyperliquid")
data class HyperliquidProperties(
    val baseUrl: String,
    val maxCandlesPerWindow: Int,
    val requestDelayMs: Long,
    /**
     * Ceiling for a single buffered HTTP response body, in bytes.
     *
     * Historically `candleSnapshot` requests spanned the whole remaining range, capped
     * server-side at ~5,000 candles (~704 KB observed for BTC 4h) — response size was set by
     * Hyperliquid, not by us, and Spring WebClient's 256 KB default silently failed a
     * backfill with `DataBufferLimitException` (it took out `xyz:XYZ100 4h` at 284 KB while
     * `xyz:NVDA 4h` at 245 KB squeaked through).
     *
     * `fetchKlines` now walks fixed windows of `maxCandlesPerWindow` candles (default 250),
     * so a worst-case response is roughly a twentieth of that 704 KB figure — around 35 KB,
     * comfortably under even the old 256 KB default. The 4 MB ceiling is kept anyway as
     * harmless headroom: it costs nothing unused, and it means a future change to window size
     * doesn't silently reopen this failure mode.
     */
    val maxInMemorySizeBytes: Int = DEFAULT_MAX_IN_MEMORY_SIZE_BYTES,
    val retry: RetryProperties = RetryProperties(),
    /** How far past its close time a candle must be before it counts as closed. */
    val closedCandleMarginMs: Long = 2_000,
) {
    init {
        require(closedCandleMarginMs >= 0) { "hyperliquid.closed-candle-margin-ms must not be negative, was $closedCandleMarginMs" }
    }

    companion object {
        /** 4 MB — headroom well beyond any response a 250-candle window can produce. */
        const val DEFAULT_MAX_IN_MEMORY_SIZE_BYTES: Int = 4 * 1024 * 1024
    }
}
