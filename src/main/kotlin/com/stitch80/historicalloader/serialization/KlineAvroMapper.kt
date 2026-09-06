package com.stitch80.historicalloader.serialization

import com.stitch80.historicalloader.model.KlineData
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.springframework.stereotype.Component

/**
 * Maps KlineData domain objects to Avro GenericRecords for Kafka serialization.
 *
 * Uses the same schema as binance-historical-data-loader for compatibility
 * with the processing core. Fields not provided by Hyperliquid (quoteVolume,
 * takerBuyBaseVolume, takerBuyQuoteVolume) default to "0".
 */
@Component
class KlineAvroMapper {

    val schema: Schema = Schema.Parser().parse(
        this::class.java.getResourceAsStream("/avro/HistoricalKlineEvent.avsc")
            ?: throw IllegalStateException("HistoricalKlineEvent.avsc not found on classpath")
    )

    fun toGenericRecord(
        kline: KlineData,
        coin: String,
        interval: String,
        ingestionTime: Long,
    ): GenericRecord = GenericData.Record(schema).apply {
        put("symbol", coin.uppercase())
        put("interval", interval)
        put("openTime", kline.openTime)
        put("closeTime", kline.closeTime)
        put("open", kline.open)
        put("high", kline.high)
        put("low", kline.low)
        put("close", kline.close)
        put("baseVolume", kline.volume)
        put("quoteVolume", "0")
        put("numberOfTrades", kline.numberOfTrades)
        put("takerBuyBaseVolume", "0")
        put("takerBuyQuoteVolume", "0")
        put("ingestionTime", ingestionTime)
        put("dataSource", "venue")
    }
}
