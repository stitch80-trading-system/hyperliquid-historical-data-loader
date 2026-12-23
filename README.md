# Hyperliquid Historical Data Loader

[![CI](https://github.com/stitch80-trading-system/hyperliquid-historical-data-loader/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/hyperliquid-historical-data-loader/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

Backfills historical klines from the Hyperliquid REST API into Kafka.

Part of a multi-repository system; the architecture and reports are in the [docs repository](https://github.com/stitch80-trading-system/docs).

## What it does

A Spring Boot (WebFlux, Kotlin coroutines) service. A REST request names a coin (or a list of
coins), an interval and a time range; background jobs fetch the candles from Hyperliquid and
publish them to Kafka as Avro. It covers main-dex perpetuals and HIP-3 assets such as `xyz:GOLD`.

## How it works

```mermaid
flowchart LR
    C[Client] -- "POST /api/v1/jobs/klines" --> J[JobService]
    J -- "create or clear topic" --> K[(Kafka)]
    J -- "POST /info candleSnapshot" --> H[Hyperliquid API]
    H -- "one fixed time window" --> J
    J -- "Avro, one awaited send per candle" --> K
    J -. schema .-> SR[Schema Registry]
    K -- "hist.hyperliquid.klines.*" --> P[Processing core]
```

- **Source.** `POST https://api.hyperliquid.xyz/info` with `type: candleSnapshot`; no
  authentication.
- **Fixed windows.** The requested range is split into windows of 250 candles and every window
  is requested. An empty or short response is not treated as the end of history: the API has
  been observed returning nothing for a valid window, and returning the most recent candles
  instead of the requested ones. Each response is cut to its own window and duplicates are
  dropped by open time.
- **Closed candles only.** A candle is published only if it had closed at least 2 s (the
  safety margin for clock differences) before the job started fetching, so the candle still
  forming is left out. No window is requested past that moment.
- **Retry.** A window request that ends in an IO error, a timeout, HTTP 429 or HTTP 5xx is
  repeated, by default up to 5 attempts in all, with a wait that starts at 1 s, doubles up to
  30 s, and is never shorter than the request delay or a `Retry-After` header. A `Retry-After`
  above 5 minutes fails the job instead. Other statuses fail the job at once. The job's error
  message names the status and the attempts.
- **Rate limiting.** `candleSnapshot` costs 20 weight out of 1200 per minute; the delay of
  1100 ms between windows is about 54 requests per minute for one job.
- **Topics.** `hist.hyperliquid.klines.<coin>.<interval>`, lowercased, with `:` replaced by
  `_` (`hist.hyperliquid.klines.xyz_gold.4h`). 1 partition, replication factor 1, unlimited
  retention; emptied before each job.
- **Records.** Schema [`HistoricalKlineEvent.avsc`](src/main/resources/avro/HistoricalKlineEvent.avsc),
  shared with the Binance loader. Fields Hyperliquid does not provide are `"0"`,
  `dataSource = "venue"`, and the key is the uppercase coin. Records carry an `X-Warmup`
  header; the first of a job also has `X-Warmup-Reset`.

## API

```bash
curl -X POST http://localhost:8092/api/v1/jobs/klines/batch \
  -H "Content-Type: application/json" \
  -d '{"coins": ["BTC", "xyz:GOLD"], "interval": "4h", "startTime": 1704067200000}'
```

There are also `POST /api/v1/jobs/klines` (one coin), `GET /api/v1/jobs/{id}` and
`GET /api/v1/jobs`. The [user guide](docs/user-guide.md) has the full request and response
reference, and [architecture](docs/architecture.md) has the component diagrams.

## Configuration

[`application.yml`](src/main/resources/application.yml):

| Key | Default | Environment variable |
|---|---|---|
| `server.port` | `8092` | |
| `hyperliquid.base-url` | `https://api.hyperliquid.xyz` | |
| `hyperliquid.max-candles-per-window` | `250` | |
| `hyperliquid.request-delay-ms` | `1100` | |
| `hyperliquid.max-in-memory-size-bytes` | `4194304` | |
| `hyperliquid.retry.max-attempts` | `5` | |
| `hyperliquid.retry.initial-backoff-ms` | `1000` | |
| `hyperliquid.retry.max-backoff-ms` | `30000` | |
| `hyperliquid.retry.request-timeout-ms` | `30000` | |
| `hyperliquid.retry.max-retry-after-ms` | `300000` | |
| `hyperliquid.closed-candle-margin-ms` | `2000` | |
| `kafka.bootstrap-servers` | `localhost:9092` | `KAFKA_BOOTSTRAP_SERVERS` |
| `kafka.schema-registry-url` | `http://localhost:8081` | `SCHEMA_REGISTRY_URL` |
| `kafka.topic-prefix` | `hist.hyperliquid.klines` | |
| `job.progress-log-interval` | `500` | |

## Build, run, test

It needs a JDK 17 toolchain, and at run time Kafka and a Confluent Schema Registry, both in
the Compose stack of the [devops repository](https://github.com/stitch80-trading-system/devops).

```bash
./gradlew build     # compile and run every test, including the live API ones
./gradlew bootRun   # start on port 8092
```

The windowing, deduplication, closed-candle, retry, job result, call counting, buffer limit,
keying and mapping tests run offline against a local HTTP server or mocks. Four classes
(`HyperliquidApiTest`, `HyperliquidHip3Test`, `HyperliquidHistoryDepthTest`,
`Hyperliquid4hDepthTest`) are exploratory probes of the live API: they need internet access,
and CI does not run them.

## Known limitations

- The 250-candle window is an empirical choice, not a guarantee; the API can still return
  nothing for a valid window. Compare loaded row counts with the expected bar count
  (`scripts/backfill_universe.py` in the devops repository does this).
- A completed job therefore does not prove the history is complete.
- The delay paces one job only, and a batch request starts its jobs in parallel.
- Job state is held in memory and is lost on restart.

## License

[MIT](LICENSE)
