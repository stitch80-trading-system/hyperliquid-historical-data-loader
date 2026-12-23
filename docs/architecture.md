# Hyperliquid Historical Data Loader — Architecture

## Overview

The Hyperliquid Historical Data Loader is a request-driven Spring Boot service that fetches historical candlestick (kline) data from the [Hyperliquid](https://hyperliquid.xyz) exchange REST API and publishes it to Apache Kafka in Avro format. It serves as the historical data ingestion layer for Hyperliquid instruments in the TradingSystem pipeline.

The service has **no predefined instrument list** — coins are specified in REST API requests at runtime.

## Technology Stack

| Layer | Technology |
|-------|------------|
| Language | Kotlin (JVM 17) |
| Framework | Spring Boot 3.x (WebFlux) |
| HTTP Client | Spring WebClient (reactive, non-blocking) |
| Concurrency | Kotlin Coroutines (SupervisorJob) |
| Messaging | Apache Kafka |
| Serialization | Apache Avro + Confluent Schema Registry |
| Metrics | Micrometer + Prometheus |
| Build | Gradle (Kotlin DSL) |

## System Context

```mermaid
flowchart LR
    subgraph External
        HL["Hyperliquid API<br/>(api.hyperliquid.xyz)"]
    end

    subgraph TradingSystem
        Loader["Historical Data Loader<br/>(this service, :8092)"]
        Kafka["Apache Kafka"]
        SR["Schema Registry"]
        Core["Processing Core<br/>(Kafka Streams)"]
        Connect["Kafka Connect<br/>(JDBC sink)"]
        DB["TimescaleDB"]
    end

    User -- "REST API<br/>POST /api/v1/jobs/klines" --> Loader
    Loader -- "POST /info<br/>(candleSnapshot)" --> HL
    HL -- "JSON candles" --> Loader
    Loader -- "Avro records" --> Kafka
    Loader -- "register schema" --> SR
    Kafka -- "hist.hyperliquid.klines.*" --> Core
    Core -- "enriched klines" --> Kafka
    Kafka --> Connect
    Connect --> DB
```

## Component Architecture

```mermaid
flowchart TD
    subgraph Controller Layer
        KC["KlineJobController<br/>/api/v1/jobs"]
        GEH["GlobalExceptionHandler"]
    end

    subgraph Service Layer
        JS["JobService<br/>(validation, orchestration)"]
    end

    subgraph Data Ingestion
        HKC["HyperliquidKlineClient<br/>(windowed fetch)"]
    end

    subgraph Kafka Layer
        KTM["KafkaTopicManager<br/>(topic create/clear)"]
        KKP["KlineKafkaProducer<br/>(ordered send)"]
        KAM["KlineAvroMapper<br/>(KlineData → Avro)"]
    end

    subgraph Configuration
        HP["HyperliquidProperties"]
        KP["KafkaProperties"]
        JP["JobProperties"]
        AC["AppConfig<br/>(WebClient, KafkaProducer, AdminClient)"]
    end

    KC --> JS
    JS --> KTM
    JS --> HKC
    JS --> KKP
    KKP --> KAM
    HP --> HKC
    HP --> AC
    KP --> KTM
    KP --> KKP
    KP --> AC
    JP --> JS
```

## Request Processing Sequence

```mermaid
sequenceDiagram
    actor User
    participant Controller as KlineJobController
    participant Service as JobService
    participant TopicMgr as KafkaTopicManager
    participant Client as HyperliquidKlineClient
    participant Producer as KlineKafkaProducer
    participant Kafka

    User->>Controller: POST /api/v1/jobs/klines
    Controller->>Service: submitJob(request)
    Service->>Service: validateRequest()
    Service-->>Controller: JobState (PENDING)
    Controller-->>User: 202 Accepted + JobResponse

    Note over Service: Background coroutine (SupervisorJob)
    Service->>Service: status → RUNNING

    Service->>TopicMgr: prepareTopicForIngestion(topic)
    alt Topic exists
        TopicMgr->>Kafka: deleteRecords()
    else Topic missing
        TopicMgr->>Kafka: createTopic()
    end

    loop Every time window (250 candles)
        Service->>Client: fetchKlines() → Flow<KlineData>
        Client->>Client: POST api.hyperliquid.xyz/info
        Client-->>Service: batch of candles

        loop Each candle
            Service->>Producer: send(topic, kline, headers)
            Producer->>Producer: KlineAvroMapper.toGenericRecord()
            Producer->>Kafka: produce (await ack)
        end

        Note over Client: delay 1100ms (rate limit)
    end

    Service->>Producer: flush()
    Service->>Service: status → COMPLETED

    User->>Controller: GET /api/v1/jobs/{id}
    Controller->>Service: getJob(id)
    Service-->>Controller: JobState
    Controller-->>User: JobResponse
```

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: Job submitted
    PENDING --> RUNNING: Coroutine starts
    RUNNING --> COMPLETED: All candles loaded
    RUNNING --> FAILED: Exception caught
    COMPLETED --> [*]
    FAILED --> [*]
```

| State | Description |
|-------|-------------|
| PENDING | Job created, queued for background execution |
| RUNNING | Coroutine launched, actively fetching and producing |
| COMPLETED | All candles delivered to Kafka, producer flushed |
| FAILED | Exception captured — `errorMessage` field contains details |

## Component Descriptions

### KlineJobController
REST controller exposing four endpoints for submitting load jobs and querying their status. Accepts single-coin and batch requests, returns `202 Accepted` with job metadata. Delegates all logic to `JobService`.

### JobService
Central orchestrator. Validates incoming requests (non-blank coin, interval, timestamps), creates `JobState` entries tracked in a `ConcurrentHashMap`, and launches background coroutines via `SupervisorJob` for fault isolation. Coordinates topic preparation, data fetching, and Kafka production. Logs progress every 500 records (configurable).

### HyperliquidKlineClient
REST client that calls Hyperliquid's `candleSnapshot` endpoint. Returns a Kotlin `Flow<KlineData>` for backpressure-friendly streaming.

Rather than chasing a cursor and stopping when a response looks exhausted, it splits the requested `[startTime, endTime]` range into fixed-size time windows — each `maxCandlesPerWindow` candles' worth of time for the interval, via the `windowsFor`/`intervalMillis` companion functions — and requests every window in order, regardless of what came back. It never infers completion from an empty or short response, because that inference proved unreliable against the live API: a wide unbounded window returns the server's most recent ~5,000 candles rather than the start of history, and an in-range window can come back empty for reasons that do not correlate with range size, start date, or subdivision. The caller's start and end times are the only signal for when to stop.

Each response is bounded to the window that was actually requested before being emitted. Windows are disjoint, so this discards responses the API anchored elsewhere and makes cross-window duplicates impossible; a strictly-increasing `openTime` check then absorbs the inclusive-boundary overlap, since a window sized for N candles has been observed returning N+1. It still delays between calls (1100ms by default) to respect rate limits (20 weight/call, 1200 weight/min).

Only candles that had closed (with a 2 s safety margin) when the fetch started are emitted, and no window is requested past that moment. Each request is retried on IO errors, timeouts, HTTP 429 and 5xx with a doubling wait (`RequestRetry.kt`).

### KafkaTopicManager
Manages Kafka topic lifecycle using `AdminClient`. Before ingestion, either creates the topic (if missing) or clears existing records (if present). Topics are created with 1 partition, replication factor 1, and infinite retention.

### KlineKafkaProducer
Sends Avro-serialized kline records to Kafka. Each send is **awaited** via `suspendCancellableCoroutine`, guaranteeing record ordering within the topic. Uses the uppercase coin as the Kafka record key. Publishes Micrometer counters for sent/failed records.

### KlineAvroMapper
Converts `KlineData` domain objects to Avro `GenericRecord` using the `HistoricalKlineEvent` schema. Sets Hyperliquid-unavailable fields (`quoteVolume`, `takerBuyBaseVolume`, `takerBuyQuoteVolume`) to `"0"` for schema compatibility with the Binance loader.

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Sequential window walk** | Preserves chronological order in Kafka topics and respects Hyperliquid's rate limits. Parallel fetching would complicate ordering guarantees. |
| **Awaited Kafka sends** | Each `send()` suspends until the broker acknowledges, ensuring records are written in order. Combined with a single-partition topic, this guarantees the processing core reads candles chronologically. |
| **SupervisorJob isolation** | Each load job runs in its own coroutine under a shared `SupervisorJob`. If one job fails (e.g., invalid coin), other concurrent jobs continue unaffected. |
| **Idempotent producer** | `enable.idempotence=true` prevents duplicate records on broker retries without requiring application-level dedup. |
| **Warmup headers** | Records carry `X-Warmup: true` and `X-Warmup-Reset: true` (first record only) headers. The processing core uses these to distinguish historical backfill data from live data and to reset indicator state. |
| **String prices** | Prices are stored as strings in both the Hyperliquid API response and Avro schema, preserving decimal precision and avoiding floating-point rounding errors. |
| **Topic clearing on re-run** | When a topic already exists, all records are deleted before re-ingestion, preventing duplicate/stale data from prior runs. |

## Avro Schema

The `HistoricalKlineEvent` schema (`src/main/resources/avro/HistoricalKlineEvent.avsc`) is designed for compatibility with the Binance historical loader so that the processing core can consume from both exchanges uniformly.

| Field | Type | Source |
|-------|------|--------|
| symbol | string | coin (uppercased) |
| interval | string | request interval |
| openTime | long | API `t` field |
| closeTime | long | API `T` field |
| open, high, low, close | string | API `o/h/l/c` fields |
| baseVolume | string | API `v` field |
| quoteVolume | string | defaults to `"0"` |
| numberOfTrades | long | API `n` field |
| takerBuyBaseVolume | string | defaults to `"0"` |
| takerBuyQuoteVolume | string | defaults to `"0"` |
| ingestionTime | long | `System.currentTimeMillis()` at send time |

## Kafka Topic Naming

Topics follow the pattern: `{prefix}.{coin}.{interval}`

- Prefix: `hist.hyperliquid.klines` (configurable)
- Coin: lowercased, colons replaced with underscores
- Examples:
  - `hist.hyperliquid.klines.btc.1d`
  - `hist.hyperliquid.klines.eth.4h`
  - `hist.hyperliquid.klines.xyz_gold.1h` (HIP-3 asset `xyz:GOLD`)

## Project Structure

```
hyperliquid-historical-data-loader/
├── build.gradle.kts
├── docs/
│   ├── architecture.md          ← this file
│   └── user-guide.md
└── src/
    ├── main/
    │   ├── kotlin/com/stitch80/historicalloader/
    │   │   ├── Application.kt
    │   │   ├── config/
    │   │   │   ├── AppConfig.kt
    │   │   │   ├── HyperliquidProperties.kt
    │   │   │   ├── RetryProperties.kt
    │   │   │   ├── KafkaProperties.kt
    │   │   │   └── JobProperties.kt
    │   │   ├── controller/
    │   │   │   ├── KlineJobController.kt
    │   │   │   └── GlobalExceptionHandler.kt
    │   │   ├── hyperliquid/
    │   │   │   ├── HyperliquidKlineClient.kt
    │   │   │   └── RequestRetry.kt
    │   │   ├── job/
    │   │   │   └── JobService.kt
    │   │   ├── kafka/
    │   │   │   ├── KlineKafkaProducer.kt
    │   │   │   └── KafkaTopicManager.kt
    │   │   ├── model/
    │   │   │   ├── JobModels.kt
    │   │   │   └── KlineData.kt
    │   │   └── serialization/
    │   │       └── KlineAvroMapper.kt
    │   └── resources/
    │       ├── application.yml
    │       └── avro/
    │           └── HistoricalKlineEvent.avsc
    └── test/
        └── kotlin/com/stitch80/historicalloader/
            ├── Hyperliquid4hDepthTest.kt          (live API)
            ├── HyperliquidApiTest.kt              (live API)
            ├── HyperliquidHip3Test.kt             (live API)
            ├── HyperliquidHistoryDepthTest.kt     (live API)
            ├── config/
            │   ├── RetryPropertiesTest.kt
            │   └── WebClientBufferLimitTest.kt
            ├── hyperliquid/
            │   ├── ApiCallCountTest.kt
            │   ├── ClosedCandleTest.kt
            │   ├── FetchKlinesOverlapDedupeTest.kt
            │   ├── FetchKlinesWindowBoundsRegressionTest.kt
            │   ├── HyperliquidKlineClientWindowingTest.kt
            │   ├── RequestRetryTest.kt
            │   └── StubKlineServer.kt
            ├── job/
            │   └── JobServiceTest.kt
            ├── kafka/
            │   └── KlineKafkaProducerTest.kt
            └── serialization/
                └── KlineAvroMapperTest.kt
```
