package com.stitch80.historicalloader.job

import com.stitch80.historicalloader.hyperliquid.HyperliquidKlineClient
import com.stitch80.historicalloader.hyperliquid.HOUR_MS
import com.stitch80.historicalloader.hyperliquid.StubKlineServer
import com.stitch80.historicalloader.hyperliquid.klinesJson
import com.stitch80.historicalloader.hyperliquid.respond
import com.stitch80.historicalloader.config.AppConfig
import com.stitch80.historicalloader.config.HyperliquidProperties
import com.stitch80.historicalloader.config.JobProperties
import com.stitch80.historicalloader.config.KafkaProperties
import com.stitch80.historicalloader.config.ProducerProperties
import com.stitch80.historicalloader.config.RetryProperties
import com.stitch80.historicalloader.config.TopicProperties
import com.stitch80.historicalloader.kafka.KafkaTopicManager
import com.stitch80.historicalloader.kafka.KlineKafkaProducer
import com.stitch80.historicalloader.model.JobState
import com.stitch80.historicalloader.model.JobStatus
import com.stitch80.historicalloader.model.LoadKlinesRequest
import com.stitch80.historicalloader.serialization.KlineAvroMapper
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

class JobServiceTest {

    private val start = 1_700_000_000_000L

    private val mockProducer = MockProducer(
        true,
        StringSerializer(),
        Serializer<GenericRecord> { _, _ -> ByteArray(0) },
    )

    private val kafkaProperties = KafkaProperties(
        bootstrapServers = "unused",
        schemaRegistryUrl = "unused",
        topicPrefix = "hist.hyperliquid.klines",
        producer = ProducerProperties("all", 3, 5, 16384, "snappy"),
        topic = TopicProperties(1, 1, -1, "delete"),
    )

    /** Runs one job against [server] to completion or failure. */
    private fun runJob(properties: HyperliquidProperties, now: Long): JobState {
        val service = JobService(
            hyperliquidClient = HyperliquidKlineClient(
                AppConfig().webClient(properties),
                properties,
                Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC),
            ),
            topicManager = mock(KafkaTopicManager::class.java),
            kafkaProducer = KlineKafkaProducer(mockProducer, KlineAvroMapper(), SimpleMeterRegistry()),
            kafkaProperties = kafkaProperties,
            jobProperties = JobProperties(500),
            meterRegistry = SimpleMeterRegistry(),
        )
        try {
            val id = service.submitJob(LoadKlinesRequest("TEST", "1h", start, now)).id
            val deadline = System.nanoTime() + 10_000_000_000L
            while (System.nanoTime() < deadline) {
                val job = service.getJob(id)!!
                if (job.status == JobStatus.COMPLETED || job.status == JobStatus.FAILED) return job
                Thread.sleep(10)
            }
            error("job did not finish")
        } finally {
            service.shutdown()
        }
    }

    @Test
    fun `a failed job names the status and the attempts`() {
        val job = StubKlineServer { _, exchange -> exchange.respond(503) }.use { server ->
            val retry = RetryProperties(maxAttempts = 2, initialBackoffMs = 1)
            runJob(HyperliquidProperties(server.baseUrl, 250, 0, retry = retry), now = start + HOUR_MS)
        }

        assertThat(job.status).isEqualTo(JobStatus.FAILED)
        assertThat(job.errorMessage).contains("HTTP 503", "2 attempt(s)")
    }

    @Test
    fun `a job that fails part way reports the records it published`() {
        val job = StubKlineServer { index, exchange ->
            if (index == 0) exchange.respond(200, klinesJson(start, start + HOUR_MS)) else exchange.respond(400)
        }.use { server ->
            runJob(HyperliquidProperties(server.baseUrl, 2, 0), now = start + 10 * HOUR_MS)
        }

        assertThat(job.status).isEqualTo(JobStatus.FAILED)
        assertThat(mockProducer.history()).hasSize(2)
        assertThat(job.recordsLoaded).isEqualTo(2)
    }

    @Test
    fun `the record count covers the published candles only`() {
        val job = StubKlineServer { _, exchange ->
            exchange.respond(200, klinesJson(start, start + HOUR_MS))
        }.use { server ->
            runJob(
                HyperliquidProperties(server.baseUrl, 250, 0),
                now = start + HOUR_MS + HOUR_MS / 2,
            )
        }

        assertThat(job.status).isEqualTo(JobStatus.COMPLETED)
        assertThat(job.recordsLoaded).isEqualTo(1)
        assertThat(mockProducer.history()).hasSize(1)
    }
}
