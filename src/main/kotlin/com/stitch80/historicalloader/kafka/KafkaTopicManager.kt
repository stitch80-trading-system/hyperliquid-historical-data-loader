package com.stitch80.historicalloader.kafka

import com.stitch80.historicalloader.config.KafkaProperties
import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.RecordsToDelete
import org.apache.kafka.common.TopicPartition
import org.springframework.stereotype.Component
import org.apache.kafka.common.config.TopicConfig as KafkaTopicConfig

/**
 * Manages Kafka topics for historical data loading.
 *
 * Responsibilities:
 *   1. Check if a topic exists
 *   2. Create topics with properties from application.yml
 *   3. Clear topic data before re-ingestion (delete all records)
 */
@Component
class KafkaTopicManager(
    private val adminClient: AdminClient,
    private val kafkaProperties: KafkaProperties,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    /**
     * Ensures the topic exists and is empty before ingestion.
     * Creates the topic if it doesn't exist; clears it if it does.
     */
    fun prepareTopicForIngestion(topicName: String) {
        val existingTopics: Set<String> = adminClient.listTopics().names().get().toSet()

        if (topicName in existingTopics) {
            logger.info { "Topic '$topicName' exists — clearing existing records" }
            clearTopic(topicName)
        } else {
            logger.info { "Topic '$topicName' does not exist — creating" }
            createTopic(topicName)
        }
    }

    private fun createTopic(topicName: String) {
        val topicConfig = kafkaProperties.topic
        val newTopic = NewTopic(
            topicName,
            topicConfig.partitions,
            topicConfig.replicationFactor,
        ).configs(
            mapOf(
                KafkaTopicConfig.RETENTION_MS_CONFIG to topicConfig.retentionMs.toString(),
                KafkaTopicConfig.CLEANUP_POLICY_CONFIG to topicConfig.cleanupPolicy,
            )
        )

        val result = adminClient.createTopics(listOf(newTopic))

        try {
            result.values()[topicName]?.get()
            logger.info {
                "Created topic '$topicName' (partitions=${topicConfig.partitions}, " +
                    "replication=${topicConfig.replicationFactor})"
            }
        } catch (e: Exception) {
            throw IllegalStateException("Failed to create topic '$topicName'", e)
        }
    }

    private fun clearTopic(topicName: String) {
        val description = adminClient.describeTopics(listOf(topicName))
            .allTopicNames().get()[topicName]
            ?: throw IllegalStateException("Topic '$topicName' not found during describe")

        val partitions = description.partitions().map { partitionInfo ->
            TopicPartition(topicName, partitionInfo.partition())
        }

        if (partitions.isEmpty()) {
            logger.warn { "Topic '$topicName' has no partitions — nothing to clear" }
            return
        }

        val endOffsets = adminClient.listOffsets(
            partitions.associateWith {
                org.apache.kafka.clients.admin.OffsetSpec.latest()
            }
        ).all().get()

        val recordsToDelete = endOffsets.entries
            .filter { it.value.offset() > 0 }
            .associate { (tp, offsetInfo) ->
                tp to RecordsToDelete.beforeOffset(offsetInfo.offset())
            }

        if (recordsToDelete.isEmpty()) {
            logger.info { "Topic '$topicName' is already empty — nothing to clear" }
            return
        }

        val deleteResult = adminClient.deleteRecords(recordsToDelete)
        deleteResult.all().get()

        val totalDeleted = recordsToDelete.values.sumOf { it.beforeOffset() }
        logger.info {
            "Cleared topic '$topicName' — deleted records before offset on " +
                "${recordsToDelete.size} partition(s), ~$totalDeleted record(s) removed"
        }
    }
}
