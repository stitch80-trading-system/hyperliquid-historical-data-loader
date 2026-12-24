package com.stitch80.historicalloader.config

import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.web.reactive.function.client.ExchangeStrategies
import org.springframework.web.reactive.function.client.WebClient
import java.time.Clock
import java.util.*

@Configuration
@EnableConfigurationProperties(HyperliquidProperties::class, KafkaProperties::class, JobProperties::class)
class AppConfig {

    @Bean
    fun clock(): Clock = Clock.systemUTC()

    @Bean
    fun webClient(hyperliquidProperties: HyperliquidProperties): WebClient =
        WebClient.builder()
            .baseUrl(hyperliquidProperties.baseUrl)
            // Hyperliquid caps candleSnapshot at ~5,000 candles (~704 KB observed); the 256 KB
            // WebClient default is below that. See HyperliquidProperties.maxInMemorySizeBytes.
            .exchangeStrategies(
                ExchangeStrategies.builder()
                    .codecs { it.defaultCodecs().maxInMemorySize(hyperliquidProperties.maxInMemorySizeBytes) }
                    .build()
            )
            .build()

    @Bean
    fun kafkaProducer(kafkaProperties: KafkaProperties): KafkaProducer<String, GenericRecord> {
        val props = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.bootstrapServers)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer::class.java.name)
            put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, kafkaProperties.schemaRegistryUrl)

            // Durability & batching
            put(ProducerConfig.ACKS_CONFIG, kafkaProperties.producer.acks)
            put(ProducerConfig.RETRIES_CONFIG, kafkaProperties.producer.retries)
            put(ProducerConfig.LINGER_MS_CONFIG, kafkaProperties.producer.lingerMs)
            put(ProducerConfig.BATCH_SIZE_CONFIG, kafkaProperties.producer.batchSize)
            put(ProducerConfig.COMPRESSION_TYPE_CONFIG, kafkaProperties.producer.compressionType)

            // Idempotent producer — prevents duplicates on retries
            put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
        }
        return KafkaProducer(props)
    }

    @Bean
    fun kafkaAdminClient(kafkaProperties: KafkaProperties): AdminClient {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.bootstrapServers)
        }
        return AdminClient.create(props)
    }
}
