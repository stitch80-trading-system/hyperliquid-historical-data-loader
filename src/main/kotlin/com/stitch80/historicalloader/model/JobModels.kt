package com.stitch80.historicalloader.model

import java.time.Instant
import java.util.UUID

/**
 * Request to load historical kline data from Hyperliquid.
 *
 * @param coin  Hyperliquid coin identifier (e.g. "BTC", "ETH", or HIP-3 format "xyz:GOLD")
 * @param interval  Kline interval (e.g. "1d", "4h")
 * @param startTime  Start of time range (epoch ms, inclusive)
 * @param endTime  End of time range (epoch ms, inclusive). Defaults to now if omitted.
 */
data class LoadKlinesRequest(
    val coin: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long? = null,
)

/**
 * Batch request to load historical kline data for multiple coins.
 */
data class BatchLoadKlinesRequest(
    val coins: List<String>,
    val interval: String,
    val startTime: Long,
    val endTime: Long? = null,
)

/**
 * Represents the current state of a data loading job.
 */
enum class JobStatus {
    PENDING,
    RUNNING,
    COMPLETED,
    FAILED,
}

/**
 * Tracks the progress and state of a historical data loading job.
 */
data class JobState(
    val id: String = UUID.randomUUID().toString(),
    val coin: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long,
    val topic: String,
    val status: JobStatus = JobStatus.PENDING,
    val recordsLoaded: Long = 0,
    val totalApiCalls: Long = 0,
    val errorMessage: String? = null,
    val createdAt: Instant = Instant.now(),
    val startedAt: Instant? = null,
    val completedAt: Instant? = null,
)

/**
 * Response DTO for job-related API calls.
 */
data class JobResponse(
    val id: String,
    val coin: String,
    val interval: String,
    val startTime: Long,
    val endTime: Long,
    val topic: String,
    val status: JobStatus,
    val recordsLoaded: Long,
    val totalApiCalls: Long,
    val errorMessage: String?,
    val createdAt: String,
    val startedAt: String?,
    val completedAt: String?,
) {
    companion object {
        fun from(state: JobState): JobResponse = JobResponse(
            id = state.id,
            coin = state.coin,
            interval = state.interval,
            startTime = state.startTime,
            endTime = state.endTime,
            topic = state.topic,
            status = state.status,
            recordsLoaded = state.recordsLoaded,
            totalApiCalls = state.totalApiCalls,
            errorMessage = state.errorMessage,
            createdAt = state.createdAt.toString(),
            startedAt = state.startedAt?.toString(),
            completedAt = state.completedAt?.toString(),
        )
    }
}
