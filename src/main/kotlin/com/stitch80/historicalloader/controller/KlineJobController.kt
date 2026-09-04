package com.stitch80.historicalloader.controller

import com.stitch80.historicalloader.job.JobService
import com.stitch80.historicalloader.model.BatchLoadKlinesRequest
import com.stitch80.historicalloader.model.JobResponse
import com.stitch80.historicalloader.model.LoadKlinesRequest
import mu.KotlinLogging
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

/**
 * REST controller for managing historical kline data loading jobs.
 *
 * Endpoints:
 *   POST /api/v1/jobs/klines        — Submit a single coin loading job
 *   POST /api/v1/jobs/klines/batch  — Submit batch loading jobs for multiple coins
 *   GET  /api/v1/jobs/{id}          — Get job status by ID
 *   GET  /api/v1/jobs               — List all jobs
 */
@RestController
@RequestMapping("/api/v1/jobs")
class KlineJobController(
    private val jobService: JobService,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    /**
     * Submit a new historical kline data loading job for a single coin.
     *
     * Example request body:
     * {
     *   "coin": "BTC",
     *   "interval": "1d",
     *   "startTime": 1704067200000
     * }
     *
     * For HIP-3 assets use the dex:symbol format:
     * {
     *   "coin": "xyz:GOLD",
     *   "interval": "4h",
     *   "startTime": 1704067200000
     * }
     */
    @PostMapping("/klines")
    fun submitKlineJob(@RequestBody request: LoadKlinesRequest): ResponseEntity<JobResponse> {
        logger.info { "Received kline loading request: $request" }

        val jobState = jobService.submitJob(request)
        return ResponseEntity
            .status(HttpStatus.ACCEPTED)
            .body(JobResponse.from(jobState))
    }

    /**
     * Submit batch loading jobs for multiple coins with the same interval and time range.
     *
     * Example request body:
     * {
     *   "coins": ["BTC", "ETH", "xyz:GOLD", "xyz:XYZ100"],
     *   "interval": "1d",
     *   "startTime": 1704067200000
     * }
     */
    @PostMapping("/klines/batch")
    fun submitBatchKlineJobs(@RequestBody request: BatchLoadKlinesRequest): ResponseEntity<List<JobResponse>> {
        logger.info { "Received batch loading request: ${request.coins.size} coins, interval=${request.interval}" }

        val jobStates = jobService.submitBatchJobs(request)
        return ResponseEntity
            .status(HttpStatus.ACCEPTED)
            .body(jobStates.map { JobResponse.from(it) })
    }

    @GetMapping("/{id}")
    fun getJob(@PathVariable id: String): ResponseEntity<JobResponse> {
        val jobState = jobService.getJob(id)
            ?: return ResponseEntity.notFound().build()

        return ResponseEntity.ok(JobResponse.from(jobState))
    }

    @GetMapping
    fun getAllJobs(): ResponseEntity<List<JobResponse>> {
        val jobs = jobService.getAllJobs().map { JobResponse.from(it) }
        return ResponseEntity.ok(jobs)
    }
}
