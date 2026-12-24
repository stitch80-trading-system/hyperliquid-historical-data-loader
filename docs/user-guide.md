# Hyperliquid Historical Data Loader — User Guide

## Prerequisites

| Requirement | Details |
|-------------|---------|
| **JDK 17** | The Gradle build uses a Java 17 toolchain |
| **Apache Kafka** | Running broker (default: `localhost:9092`) |
| **Confluent Schema Registry** | Running instance (default: `http://localhost:8081`) |
| **Network access** | Outbound HTTPS to `api.hyperliquid.xyz` |

In the TradingSystem Docker setup, Kafka and Schema Registry are provided by the Docker Compose stack in the [devops repository](https://github.com/stitch80-trading-system/devops).

## Building

```bash
cd hyperliquid-historical-data-loader

# Build the project
./gradlew build

# Build without running tests
./gradlew build -x test

# Build a fat JAR
./gradlew bootJar
```

The output JAR is located at `build/libs/hyperliquid-historical-data-loader-1.0.0-SNAPSHOT.jar`.

## Running

### Option 1: Gradle

```bash
./gradlew bootRun
```

### Option 2: JAR

```bash
java -jar build/libs/hyperliquid-historical-data-loader-1.0.0-SNAPSHOT.jar
```

### Option 3: With environment overrides

```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
SCHEMA_REGISTRY_URL=http://schema-registry:8081 \
java -jar build/libs/hyperliquid-historical-data-loader-1.0.0-SNAPSHOT.jar
```

The service starts on **port 8092** by default.

## Configuration Reference

All properties are defined in `src/main/resources/application.yml`.

### Server

| Property | Default | Description |
|----------|---------|-------------|
| `server.port` | `8092` | HTTP server port |

### Hyperliquid API

| Property | Default | Description |
|----------|---------|-------------|
| `hyperliquid.base-url` | `https://api.hyperliquid.xyz` | Hyperliquid REST API base URL |
| `hyperliquid.max-candles-per-window` | `250` | Size of each request window, in candles' worth of time for the interval. Not a Hyperliquid limit on response size — the client walks the requested range in fixed windows because neither an empty nor a short response can be trusted to mean history is exhausted. Chosen empirically: 500, 400 and 360 return zero rows for ARB 4h from 2023-03-22 while 300 and below return the correct data. |
| `hyperliquid.request-delay-ms` | `1100` | Delay in ms between paginated API calls for rate limiting |
| `hyperliquid.max-in-memory-size-bytes` | `4194304` | Largest HTTP response body the client will buffer |
| `hyperliquid.retry.max-attempts` | `5` | Attempts per request, the first included, for IO errors, timeouts, HTTP 429 and 5xx. Other statuses are not retried |
| `hyperliquid.retry.initial-backoff-ms` | `1000` | Wait before the second attempt; doubles after each one, and is never shorter than the request delay or a `Retry-After` header |
| `hyperliquid.retry.max-backoff-ms` | `30000` | Ceiling on the doubling |
| `hyperliquid.retry.request-timeout-ms` | `30000` | An attempt with no complete response after this long counts as failed |
| `hyperliquid.retry.max-retry-after-ms` | `300000` | A `Retry-After` longer than this fails the job instead of being waited out |
| `hyperliquid.closed-candle-margin-ms` | `2000` | A candle counts as closed only this long after its close time, to allow for clock differences |

### Kafka

| Property | Default | Env Override | Description |
|----------|---------|--------------|-------------|
| `kafka.bootstrap-servers` | `localhost:9092` | `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker addresses |
| `kafka.schema-registry-url` | `http://localhost:8081` | `SCHEMA_REGISTRY_URL` | Confluent Schema Registry URL |
| `kafka.topic-prefix` | `hist.hyperliquid.klines` | — | Kafka topic name prefix |

### Kafka Producer

| Property | Default | Description |
|----------|---------|-------------|
| `kafka.producer.acks` | `all` | Wait for all replicas to acknowledge |
| `kafka.producer.retries` | `3` | Retry failed sends up to 3 times |
| `kafka.producer.linger-ms` | `5` | Wait 5ms to accumulate batch before sending |
| `kafka.producer.batch-size` | `16384` | Max batch size in bytes (16 KB) |
| `kafka.producer.compression-type` | `snappy` | Compression codec |

### Kafka Topic Defaults

| Property | Default | Description |
|----------|---------|-------------|
| `kafka.topic.partitions` | `1` | Partitions per auto-created topic |
| `kafka.topic.replication-factor` | `1` | Replication factor |
| `kafka.topic.retention-ms` | `-1` | Record retention (`-1` = unlimited) |
| `kafka.topic.cleanup-policy` | `delete` | Cleanup policy |

### Job

| Property | Default | Description |
|----------|---------|-------------|
| `job.progress-log-interval` | `500` | Log progress every N records |

### Monitoring

| Property | Default | Description |
|----------|---------|-------------|
| `management.endpoints.web.exposure.include` | `health,info,prometheus,metrics` | Exposed actuator endpoints |

## API Reference

Base URL: `http://localhost:8092`

---

### Submit a Single-Coin Job

**`POST /api/v1/jobs/klines`**

Starts a background job to load historical klines for one instrument.

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines \
  -H "Content-Type: application/json" \
  -d '{
    "coin": "BTC",
    "interval": "1d",
    "startTime": 1672531200000,
    "endTime": 1704067200000
  }'
```

**Request body:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `coin` | string | yes | Coin identifier (e.g. `"BTC"`, `"ETH"`, or HIP-3 format `"xyz:GOLD"`) |
| `interval` | string | yes | Kline interval (see [Supported Intervals](#supported-intervals)) |
| `startTime` | long | yes | Start time as epoch milliseconds (inclusive) |
| `endTime` | long | no | End time as epoch milliseconds (inclusive). Defaults to current time. Only candles closed when the fetch starts are published |

**Response:** `202 Accepted`

```json
{
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "coin": "BTC",
  "interval": "1d",
  "startTime": 1672531200000,
  "endTime": 1704067200000,
  "topic": "hist.hyperliquid.klines.btc.1d",
  "status": "PENDING",
  "recordsLoaded": 0,
  "totalApiCalls": 0,
  "errorMessage": null,
  "createdAt": "2024-01-15T10:30:00Z",
  "startedAt": null,
  "completedAt": null
}
```

---

### Submit a Batch Job

**`POST /api/v1/jobs/klines/batch`**

Starts parallel background jobs for multiple instruments with the same interval and time range.

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines/batch \
  -H "Content-Type: application/json" \
  -d '{
    "coins": ["BTC", "ETH", "SOL", "xyz:GOLD"],
    "interval": "4h",
    "startTime": 1672531200000,
    "endTime": 1704067200000
  }'
```

**Request body:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `coins` | string[] | yes | List of coin identifiers |
| `interval` | string | yes | Kline interval |
| `startTime` | long | yes | Start time (epoch ms) |
| `endTime` | long | no | End time (epoch ms). Defaults to current time. Only candles closed when each job's fetch starts are published |

**Response:** `202 Accepted` — array of `JobResponse` objects, one per coin.

---

### Get Job Status

**`GET /api/v1/jobs/{id}`**

```bash
curl http://localhost:8092/api/v1/jobs/a1b2c3d4-e5f6-7890-abcd-ef1234567890
```

**Response:** `200 OK`

```json
{
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "coin": "BTC",
  "interval": "1d",
  "startTime": 1672531200000,
  "endTime": 1704067200000,
  "topic": "hist.hyperliquid.klines.btc.1d",
  "status": "COMPLETED",
  "recordsLoaded": 366,
  "totalApiCalls": 2,
  "errorMessage": null,
  "createdAt": "2024-01-15T10:30:00Z",
  "startedAt": "2024-01-15T10:30:00.050Z",
  "completedAt": "2024-01-15T10:30:02.150Z"
}
```

Returns `404 Not Found` if the job ID does not exist.

---

### List All Jobs

**`GET /api/v1/jobs`**

```bash
curl http://localhost:8092/api/v1/jobs
```

**Response:** `200 OK` — array of all `JobResponse` objects, sorted by creation time (newest first).

---

## Supported Intervals

| Minutes | Hours | Days/Weeks/Months |
|---------|-------|-------------------|
| `1m` | `1h` | `1d` |
| `3m` | `2h` | `3d` |
| `5m` | `4h` | `1w` |
| `15m` | `8h` | `1M` |
| `30m` | `12h` | |

## HIP-3 Assets (Traditional Instruments)

Hyperliquid's HIP-3 protocol enables trading of traditional assets (commodities, indices) via builder-deployed perpetual markets. These use a colon-separated naming format:

| Coin format | Kafka topic | Description |
|-------------|-------------|-------------|
| `BTC` | `hist.hyperliquid.klines.btc.1d` | Standard perpetual |
| `xyz:GOLD` | `hist.hyperliquid.klines.xyz_gold.1d` | HIP-3 gold |
| `xyz:XYZ100` | `hist.hyperliquid.klines.xyz_xyz100.4h` | HIP-3 index |

The colon (`:`) is replaced with an underscore (`_`) in Kafka topic names.

## Validation Rules

The service validates all requests before accepting them. Invalid requests return `400 Bad Request`:

| Rule | Error Message |
|------|---------------|
| Coin is blank | `Coin must not be blank` |
| Invalid interval | `Invalid interval 'X'. Valid intervals: [1m, 3m, 5m, ...]` |
| startTime ≤ 0 | `startTime must be a positive epoch timestamp in milliseconds` |
| startTime < 10,000,000,000 | `startTime appears to be in seconds (X). Expected milliseconds — did you mean X000?` |
| endTime < 10,000,000,000 | `endTime appears to be in seconds (X). Expected milliseconds — did you mean X000?` |
| endTime ≤ startTime | `endTime must be after startTime` |

**Common mistake:** passing Unix timestamps in seconds instead of milliseconds. The service detects this and suggests the corrected value.

## Monitoring

### Health Check

```bash
curl http://localhost:8092/health
```

### Prometheus Metrics

```bash
curl http://localhost:8092/prometheus
```

**Application-specific metrics:**

| Metric | Type | Description |
|--------|------|-------------|
| `historical_loader.kafka.records.sent` | Counter | Total records successfully sent to Kafka |
| `historical_loader.kafka.records.failed` | Counter | Total records that failed to send |
| `historical_loader.job.duration` | Timer | Job execution duration |

### Application Info

```bash
curl http://localhost:8092/info
```

## Troubleshooting

### Job stuck in RUNNING status

The job is still fetching data. For large time ranges with small intervals (e.g., `1m` over a year), the process can take a long time due to sequential pagination with 1100ms delays between API calls.

**Estimate:** one request per 250-candle window, at most about 54 requests/minute. Loading 1 year of 1-minute data (525,600 candles) takes 2,103 requests, or about 39 minutes plus response time.

### Job failed with connection error

A `KlineRequestException` message names the HTTP status, or the error type, and the number of attempts made.

Check that the service has outbound HTTPS access to `api.hyperliquid.xyz`. If behind a proxy, configure it via standard JVM proxy properties.

### Job failed with Kafka error

Verify that Kafka and Schema Registry are running and reachable:

```bash
# Check Kafka
docker exec kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:9090

# Check Schema Registry
curl http://localhost:8081/subjects
```

### "startTime appears to be in seconds" error

Timestamps must be in **milliseconds** since epoch (13 digits), not seconds (10 digits).

```
# Wrong (seconds):  1704067200
# Correct (ms):     1704067200000
```

### Topic already has data from a previous run

The service automatically clears existing topic data before re-ingestion. If you submit a job for the same coin+interval, previous records are deleted and the topic is repopulated from scratch.

### Rate limiting / API errors

The default delay of 1100ms between requests provides a safe margin below Hyperliquid's rate limit (1200 weight/min, 20 weight per `candleSnapshot`). If you encounter rate limit errors, increase `hyperliquid.request-delay-ms` in `application.yml`.

## Usage Examples

### Load BTC daily data for 2023

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines \
  -H "Content-Type: application/json" \
  -d '{
    "coin": "BTC",
    "interval": "1d",
    "startTime": 1672531200000,
    "endTime": 1703980800000
  }'
```

### Load multiple instruments for backtesting

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines/batch \
  -H "Content-Type: application/json" \
  -d '{
    "coins": ["BTC", "ETH", "SOL"],
    "interval": "4h",
    "startTime": 1672531200000
  }'
```

### Load HIP-3 gold data

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines \
  -H "Content-Type: application/json" \
  -d '{
    "coin": "xyz:GOLD",
    "interval": "1d",
    "startTime": 1704067200000
  }'
```

### Monitor job progress

```bash
# Get the job ID from the submit response, then poll:
curl http://localhost:8092/api/v1/jobs/YOUR_JOB_ID

# Or list all jobs to see overall status:
curl http://localhost:8092/api/v1/jobs
```
