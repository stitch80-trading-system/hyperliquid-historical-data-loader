package com.stitch80.historicalloader.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "kafka")
data class KafkaProperties(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val topicPrefix: String,
    val producer: ProducerProperties,
    val topic: TopicProperties,
) {
    /**
     * Builds topic name following the convention: hist.hyperliquid.klines.<coin>.<interval>
     * HIP-3 coins like "xyz:GOLD" have the colon replaced with underscore.
     * Example: hist.hyperliquid.klines.btc.1d, hist.hyperliquid.klines.xyz_gold.4h
     */
    fun topicName(coin: String, interval: String): String {
        val safeCoin = coin.lowercase().replace(":", "_")
        return "$topicPrefix.$safeCoin.$interval"
    }
}

data class ProducerProperties(
    val acks: String,
    val retries: Int,
    val lingerMs: Int,
    val batchSize: Int,
    val compressionType: String,
)

data class TopicProperties(
    val partitions: Int,
    val replicationFactor: Short,
    val retentionMs: Long,
    val cleanupPolicy: String,
)
