# llm-batch-scheduler

[![CI](https://github.com/kishore2797/llm-batch-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/kishore2797/llm-batch-scheduler/actions/workflows/ci.yml)

Zero-dependency, token-aware async LLM batch queue and scheduler for Node.js 24+ (ESM).

Designed for high-throughput LLM workloads where naive concurrency pools hit `429 Too Many Requests` or burn token budgets unevenly.

## Architecture

```mermaid
flowchart LR
    In["Job / JSONL Batch"] --> Dedup{"Idempotency Key"}
    Dedup -- "Duplicate" --> Existing["Return Existing Promise"]
    Dedup -- "New" --> Lanes["Priority Lanes (high > normal > low)"]
    Lanes --> RL["Sliding-Window Rate Limiter (RPM & TPM)"]
    RL -- "Budget Available" --> Sem["Bounded Concurrency Semaphore"]
    RL -- "Window Full" --> Pace["Pace Timer"]
    Pace --> RL
    Sem --> Exec["Async Handler + Timeout"]
    Exec -- "Success" --> Reconcile["Adjust Actual Tokens + Telemetry"]
    Exec -- "429 / 503 / Timeout" --> Retry{"Attempts <= maxRetries?"}
    Retry -- "Yes" --> Backoff["Exp Backoff + Jitter + Retry-After"]
    Backoff --> Lanes
    Retry -- "No / Permanent Error" --> DLQ["Dead-Letter Queue (DLQ)"]
    Sem -. "Metrics" .-> HTTP["HTTP Server (/health, /stats, /dlq)"]
```

## Features

- **Priority Lanes (`high`, `normal`, `low`)**: Strict priority scheduling with deterministic FIFO ordering within each lane.
- **Sliding-Window Rate Limiter (`src/rate-limiter.mjs`)**: Enforces both Requests Per Minute (RPM) and Tokens Per Minute (TPM) budgets with O(1) amortized pruning and post-execution token reconciliation.
- **Bounded Concurrency & Retries (`src/scheduler.mjs`)**: Concurrency semaphore, exponential backoff + jitter on transient errors (`429`, `503`, `408`, `502`, `504`, `TimeoutError`), and `Retry-After` header/property respect.
- **Dead-Letter Queue (DLQ)**: Routes exhausted retries and permanent failures (`400`, `401`, `422`, `TokenBudgetExceededError`, etc.) to an inspectable DLQ with full error and timing context.
- **Idempotency Deduplication & Telemetry**: Deduplicates concurrent/repeat submissions sharing an `idempotencyKey` and records `queued_ms`, `exec_ms`, `attempts`, and `tokens_used` per job.
- **JSONL Batch Processor & HTTP Observability (`src/batch.mjs`, `src/server.mjs`)**: Stream `.jsonl` batches and expose `GET /health`, `GET /stats`, and `GET /dlq` over `node:http`.

## Quickstart

Requires **Node.js 24+**. Zero external dependencies.

### Run the CLI Demo

```bash
node src/cli.mjs demo
```

The demo submits a 20-request multi-priority batch with injected `429` responses (including `Retry-After`), a permanent `400` failure, and a duplicate `idempotencyKey`, then prints throughput, latency, token usage, and DLQ summary.

### Process a JSONL Batch File

```bash
node src/cli.mjs run ./jobs.jsonl --rpm 60 --tpm 100000 --concurrency 4 --out ./results.jsonl --dlq ./dlq.jsonl
```

### Programmatic API

```js
import { BatchScheduler, createObservabilityServer } from './src/index.mjs';

const scheduler = new BatchScheduler({
  maxConcurrency: 4,
  rpm: 60,
  tpm: 100_000,
  maxRetries: 3,
  baseDelayMs: 100,
  handler: async (job, { attempt, signal }) => {
    // Call your LLM provider here
    return {
      text: `Response for ${job.id}`,
      tokensUsed: job.estimatedTokens,
    };
  },
});

const server = createObservabilityServer(scheduler, { port: 8080 });
await server.start();

const result = await scheduler.submit({
  id: 'req-1',
  priority: 'high',
  estimatedTokens: 500,
  idempotencyKey: 'user-123-req-1',
  payload: { prompt: 'Summarize quarterly metrics.' },
});

console.log(result.telemetry);
// { queued_ms: 0, exec_ms: 12, attempts: 1, tokens_used: 500 }

await server.close();
scheduler.shutdown();
```

## HTTP Observability Endpoints

- `GET /health`: Returns `{ status: "ok", uptimeMs, active, queueDepth }`
- `GET /stats`: Returns queue depth per lane, active count, completed, failed, retries, deduplicated count, DLQ count, total tokens used, and sliding-window RPM/TPM utilization
- `GET /dlq`: Returns `{ count, items }` for all dead-lettered jobs

## Running Tests

```bash
npm test
# or
node --test tests/*.test.mjs
```

## License

MIT — Copyright (c) 2026 Kishore K
