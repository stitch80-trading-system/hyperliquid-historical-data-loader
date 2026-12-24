package com.stitch80.historicalloader.job

import com.stitch80.historicalloader.config.JobProperties
import com.stitch80.historicalloader.config.KafkaProperties
import com.stitch80.historicalloader.hyperliquid.HyperliquidKlineClient
import com.stitch80.historicalloader.kafka.KafkaTopicManager
import com.stitch80.historicalloader.kafka.KlineKafkaProducer
import com.stitch80.historicalloader.model.BatchLoadKlinesRequest
import com.stitch80.historicalloader.model.JobState
import com.stitch80.historicalloader.model.JobStatus
import com.stitch80.historicalloader.model.LoadKlinesRequest
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.onEach
import mu.KotlinLogging
import org.apache.kafka.common.header.internals.RecordHeaders
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Orchestrates the historical kline data loading process from Hyperliquid.
 *
 * Responsibilities:
 *   1. Validate incoming requests
 *   2. Create and track job state
 *   3. Launch background coroutine for the loading pipeline:
 *      - Prepare Kafka topic (create or clear)
 *      - Paginate through Hyperliquid API
 *      - Produce Avro records to Kafka
 *   4. Expose job status for polling
 *   5. Support batch requests for loading multiple coins at once
 *
 * Uses a SupervisorJob so individual job failures don't cancel other running jobs.
 */
@Service
class JobService(
    private val hyperliquidClient: HyperliquidKlineClient,
    private val topicManager: KafkaTopicManager,
    private val kafkaProducer: KlineKafkaProducer,
    private val kafkaProperties: KafkaProperties,
    private val jobProperties: JobProperties,
    meterRegistry: MeterRegistry,
) {

    private val jobs = ConcurrentHashMap<String, JobState>()

    private val supervisorJob = SupervisorJob()
    private val jobScope = CoroutineScope(Dispatchers.IO + supervisorJob)

    private val jobDurationTimer: Timer = Timer.builder("historical_loader.job.duration")
        .description("Duration of historical data loading jobs")
        .register(meterRegistry)

    /**
     * Submits a new kline loading job for a single coin.
     */
    fun submitJob(request: LoadKlinesRequest): JobState {
        val resolvedEndTime = request.endTime ?: System.currentTimeMillis()
        validateRequest(request, resolvedEndTime)

        val topicName = kafkaProperties.topicName(request.coin, request.interval)

        val job = JobState(
            coin = request.coin,
            interval = request.interval,
            startTime = request.startTime,
            endTime = resolvedEndTime,
            topic = topicName,
        )

        jobs[job.id] = job
        logger.info { "Job ${job.id} created — ${job.coin}/${job.interval} -> $topicName" }

        jobScope.launch {
            executeJob(job.id, request.coin, request.interval, request.startTime, resolvedEndTime)
        }

        return job
    }

    /**
     * Submits batch loading jobs for multiple coins with the same interval and time range.
     * Returns a list of created job states.
     */
    fun submitBatchJobs(request: BatchLoadKlinesRequest): List<JobState> {
        val resolvedEndTime = request.endTime ?: System.currentTimeMillis()

        return request.coins.map { coin ->
            val singleRequest = LoadKlinesRequest(
                coin = coin,
                interval = request.interval,
                startTime = request.startTime,
                endTime = resolvedEndTime,
            )
            submitJob(singleRequest)
        }
    }

    fun getJob(jobId: String): JobState? = jobs[jobId]

    fun getAllJobs(): List<JobState> = jobs.values.toList()
        .sortedByDescending { it.createdAt }

    private suspend fun executeJob(
        jobId: String,
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ) {
        updateJob(jobId) { copy(status = JobStatus.RUNNING, startedAt = Instant.now()) }
        logger.info { "Job $jobId starting execution" }

        val sample = Timer.start()

        // Declared outside the try so the catch block can report how many calls were
        // made and how many records were published before the failure.
        var apiCalls = 0L
        var recordCount = 0L

        try {
            val job = jobs[jobId]
                ?: throw IllegalStateException("Job $jobId not found in registry")
            val topicName = job.topic

            logger.info { "Job $jobId — preparing topic '$topicName'" }
            topicManager.prepareTopicForIngestion(topicName)

            var firstRecord = true

            hyperliquidClient.fetchKlines(
                coin = coin,
                interval = interval,
                startTime = startTime,
                endTime = endTime,
                onApiCall = { apiCalls = it },
            ).onEach { kline ->
                val headers = RecordHeaders().apply {
                    add(WARMUP_HEADER, "true".toByteArray())
                    if (firstRecord) {
                        firstRecord = false
                        add(RESET_STATE_HEADER, "true".toByteArray())
                    }
                }

                kafkaProducer.send(topicName, kline, coin, interval, headers)
                recordCount++

                if (recordCount % jobProperties.progressLogInterval == 0L) {
                    updateJob(jobId) { copy(recordsLoaded = recordCount, totalApiCalls = apiCalls) }
                    logger.info { "Job $jobId — progress: $recordCount records loaded" }
                }
            }.collect()

            kafkaProducer.flush()

            updateJob(jobId) {
                copy(
                    status = JobStatus.COMPLETED,
                    recordsLoaded = recordCount,
                    totalApiCalls = apiCalls,
                    completedAt = Instant.now(),
                )
            }

            sample.stop(jobDurationTimer)
            logger.info { "Job $jobId completed — $recordCount records loaded to '$topicName'" }

        } catch (e: Exception) {
            logger.error(e) { "Job $jobId failed" }
            updateJob(jobId) {
                copy(
                    status = JobStatus.FAILED,
                    errorMessage = "${e::class.simpleName}: ${e.message}",
                    // Recorded on failure too: how far a job got before dying is the first
                    // thing you want when diagnosing a rate limit or a truncated backfill.
                    recordsLoaded = recordCount,
                    totalApiCalls = apiCalls,
                    completedAt = Instant.now(),
                )
            }
            sample.stop(jobDurationTimer)
        }
    }

    private fun updateJob(jobId: String, update: JobState.() -> JobState) {
        jobs.compute(jobId) { _, existing ->
            existing?.update() ?: throw IllegalStateException("Job $jobId not found")
        }
    }

    @PreDestroy
    fun shutdown() {
        logger.info { "Shutting down — cancelling running jobs and waiting for completion..." }
        jobScope.cancel()
        runBlocking {
            supervisorJob.children.forEach { it.join() }
        }
        logger.info { "All jobs stopped" }
    }

    companion object {
        private val logger = KotlinLogging.logger {}

        private const val WARMUP_HEADER = "X-Warmup"
        private const val RESET_STATE_HEADER = "X-Warmup-Reset"
        private const val MIN_TIMESTAMP_MS = 10_000_000_000L
    }

    private fun validateRequest(request: LoadKlinesRequest, resolvedEndTime: Long) {
        require(request.coin.isNotBlank()) { "Coin must not be blank" }
        require(request.interval in HyperliquidKlineClient.VALID_INTERVALS) {
            "Invalid interval '${request.interval}'. Valid intervals: ${HyperliquidKlineClient.VALID_INTERVALS}"
        }
        require(request.startTime > 0) { "startTime must be a positive epoch timestamp in milliseconds" }
        require(request.startTime >= MIN_TIMESTAMP_MS) {
            "startTime appears to be in seconds (${request.startTime}). " +
                "Expected milliseconds — did you mean ${request.startTime * 1000}?"
        }
        request.endTime?.let { endTime ->
            require(endTime >= MIN_TIMESTAMP_MS) {
                "endTime appears to be in seconds ($endTime). " +
                    "Expected milliseconds — did you mean ${endTime * 1000}?"
            }
        }
        require(resolvedEndTime > request.startTime) { "endTime must be after startTime" }
    }
}
