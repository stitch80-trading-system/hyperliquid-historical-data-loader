package com.stitch80.historicalloader.kafka

import com.stitch80.historicalloader.model.KlineData
import com.stitch80.historicalloader.serialization.KlineAvroMapper
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.suspendCancellableCoroutine
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.Headers
import org.springframework.stereotype.Component
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Kafka producer for historical kline data with Avro serialization.
 *
 * Uses suspendCancellableCoroutine to convert the async Kafka send callback
 * into a coroutine-friendly suspend function. This allows the job service to
 * await each send — guaranteeing ordering in the topic.
 */
@Component
class KlineKafkaProducer(
    private val kafkaProducer: Producer<String, GenericRecord>,
    private val klineAvroMapper: KlineAvroMapper,
    meterRegistry: MeterRegistry,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private val sentCounter: Counter = Counter.builder("historical_loader.kafka.records.sent")
        .description("Total Avro records successfully sent to Kafka")
        .register(meterRegistry)

    private val failedCounter: Counter = Counter.builder("historical_loader.kafka.records.failed")
        .description("Total Kafka send failures")
        .register(meterRegistry)

    /**
     * Sends a single kline record to the specified Kafka topic and awaits acknowledgement.
     *
     * @param headers optional Kafka headers to attach (e.g. warmup reset marker for backtest state reset)
     */
    suspend fun send(
        topic: String,
        kline: KlineData,
        coin: String,
        interval: String,
        headers: Headers? = null,
    ) {
        val ingestionTime = System.currentTimeMillis()
        val avroRecord = klineAvroMapper.toGenericRecord(kline, coin, interval, ingestionTime)

        // Key by uppercase coin — matches the realtime hyperliquid producer, so a symbol's
        // records stay on one partition number per topic even if partition counts are ever
        // raised. The downstream IndicatorProcessor keeps state per task; scattering a
        // symbol's candles across partitions would fragment its indicator state.
        val key = coin.uppercase()
        val producerRecord = if (headers != null) {
            ProducerRecord(topic, null, null, key, avroRecord, headers)
        } else {
            ProducerRecord(topic, key, avroRecord)
        }

        suspendCancellableCoroutine { continuation ->
            kafkaProducer.send(producerRecord) { metadata, exception ->
                if (exception != null) {
                    failedCounter.increment()
                    logger.error(exception) { "Failed to send kline to $topic (openTime=${kline.openTime})" }
                    continuation.resumeWithException(exception)
                } else {
                    sentCounter.increment()
                    logger.trace {
                        "Sent kline to ${metadata.topic()} " +
                            "partition=${metadata.partition()} offset=${metadata.offset()}"
                    }
                    continuation.resume(Unit)
                }
            }
        }
    }

    /**
     * Flushes any buffered records to the broker.
     */
    fun flush() {
        kafkaProducer.flush()
    }
}
