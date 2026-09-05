package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "hyperliquid")
data class HyperliquidProperties(
    val baseUrl: String,
    val maxCandlesPerRequest: Int,
    val requestDelayMs: Long,
    /**
     * Ceiling for a single buffered HTTP response body, in bytes.
     *
     * `candleSnapshot` requests span the whole remaining range and are capped server-side at
     * ~5,000 candles, so response size is set by Hyperliquid, not by us. Measured worst case
     * is ~704 KB (BTC 4h, 5,000 candles). Spring WebClient defaults to 256 KB, which is below
     * that and silently fails a backfill with `DataBufferLimitException` — it took out
     * `xyz:XYZ100 4h` (284 KB) while `xyz:NVDA 4h` (245 KB) squeaked through.
     *
     * This is a ceiling, not an allocation. The default leaves ~6x headroom.
     */
    val maxInMemorySizeBytes: Int = DEFAULT_MAX_IN_MEMORY_SIZE_BYTES,
) {
    companion object {
        /** 4 MB — roughly 6x Hyperliquid's measured worst-case response. */
        const val DEFAULT_MAX_IN_MEMORY_SIZE_BYTES: Int = 4 * 1024 * 1024
    }
}
