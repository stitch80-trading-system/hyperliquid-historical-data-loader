package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "hyperliquid")
data class HyperliquidProperties(
    val baseUrl: String,
    val maxCandlesPerRequest: Int,
    val requestDelayMs: Long,
)
