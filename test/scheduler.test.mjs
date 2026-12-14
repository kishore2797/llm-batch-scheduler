import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { BatchScheduler } from '../src/scheduler.mjs';

test('executes jobs in strict priority order (high > normal > low) with FIFO within each lane', async () => {
  const executed = [];
  const scheduler = new BatchScheduler({
    maxConcurrency: 1,
    rpm: 100,
    tpm: 100_000,
    handler: async (job) => {
      executed.push(job.id);
      await sleep(5);
      return { ok: true, tokensUsed: job.estimatedTokens };
    },
  });

  // Submit synchronously before microtask pump runs
  const jobs = [
    scheduler.submit({ id: 'low-1', priority: 'low', estimatedTokens: 10 }),
    scheduler.submit({ id: 'norm-1', priority: 'normal', estimatedTokens: 10 }),
    scheduler.submit({ id: 'high-1', priority: 'high', estimatedTokens: 10 }),
    scheduler.submit({ id: 'low-2', priority: 'low', estimatedTokens: 10 }),
    scheduler.submit({ id: 'high-2', priority: 'high', estimatedTokens: 10 }),
    scheduler.submit({ id: 'norm-2', priority: 'normal', estimatedTokens: 10 }),
  ];

  await Promise.all(jobs);
  assert.deepEqual(executed, ['high-1', 'high-2', 'norm-1', 'norm-2', 'low-1', 'low-2']);
  scheduler.shutdown();
});

test('enforces bounded concurrency semaphore', async () => {
  let inFlight = 0;
  let peakInFlight = 0;

  const scheduler = new BatchScheduler({
    maxConcurrency: 2,
    rpm: 100,
    tpm: 100_000,
    handler: async () => {
      inFlight += 1;
      peakInFlight = Math.max(peakInFlight, inFlight);
      await sleep(20);
      inFlight -= 1;
      return { tokensUsed: 10 };
    },
  });

  await scheduler.submitBatch(
    Array.from({ length: 6 }, (_, i) => ({ id: `c-${i}`, estimatedTokens: 10 })),
  );

  assert.equal(peakInFlight, 2);
  scheduler.shutdown();
});

test('paces execution across RPM and TPM sliding windows', async () => {
  const startTimes = [];
  const scheduler = new BatchScheduler({
    maxConcurrency: 4,
    rpm: 2,
    tpm: 150,
    windowMs: 80,
    handler: async (job) => {
      startTimes.push(Date.now());
      return { tokensUsed: job.estimatedTokens };
    },
  });

  const t0 = Date.now();
  await scheduler.submitBatch([
    { id: 'w-1', estimatedTokens: 70 },
    { id: 'w-2', estimatedTokens: 70 },
    { id: 'w-3', estimatedTokens: 70 },
  ]);
  const elapsed = Date.now() - t0;

  assert.equal(startTimes.length, 3);
  assert.ok(elapsed >= 70, `Expected window pacing >= 70ms, got ${elapsed}ms`);
  scheduler.shutdown();
});

test('retries transient 429 with Retry-After and eventually succeeds', async () => {
  let attempts = 0;
  const timestamps = [];

  const scheduler = new BatchScheduler({
    maxConcurrency: 2,
    rpm: 50,
    tpm: 50_000,
    maxRetries: 3,
    baseDelayMs: 10,
    jitterRatio: 0,
    handler: async () => {
      attempts += 1;
      timestamps.push(Date.now());
      if (attempts < 3) {
        const err = new Error('Too Many Requests');
        err.status = 429;
        err.headers = { 'retry-after': '0.05' }; // 50ms
        throw err;
      }
      return { ok: true, tokensUsed: 42 };
    },
  });

  const res = await scheduler.submit({ id: 'retry-job', estimatedTokens: 50 });
  assert.equal(res.status, 'completed');
  assert.equal(res.telemetry.attempts, 3);
  assert.equal(res.telemetry.tokens_used, 42);
  assert.ok(res.telemetry.queued_ms >= 0);
  assert.ok(res.telemetry.exec_ms >= 0);

  // Verify Retry-After (~50ms) was respected between attempts
  const gap1 = timestamps[1] - timestamps[0];
  assert.ok(gap1 >= 40, `Expected Retry-After >= 40ms, got ${gap1}ms`);
  assert.equal(scheduler.getStats().retries, 2);
  scheduler.shutdown();
});

test('routes permanent errors and exhausted retries to Dead-Letter Queue (DLQ)', async () => {
  const scheduler = new BatchScheduler({
    maxConcurrency: 2,
    maxRetries: 2,
    baseDelayMs: 5,
    jitterRatio: 0,
    handler: async (job) => {
      if (job.id === 'perm-fail') {
        const err = new Error('Bad Request');
        err.status = 400;
        throw err;
      }
      const err = new Error('Service Unavailable');
      err.status = 503;
      throw err;
    },
  });

  const batch = await scheduler.submitBatch([
    { id: 'perm-fail', priority: 'high', estimatedTokens: 20, payload: { a: 1 } },
    { id: 'exhausted', priority: 'normal', estimatedTokens: 30, payload: { b: 2 } },
  ]);

  assert.equal(batch.completed.length, 0);
  assert.equal(batch.failed.length, 2);
  assert.equal(batch.dlq.length, 2);

  const perm = batch.dlq.find((d) => d.id === 'perm-fail');
  const exhausted = batch.dlq.find((d) => d.id === 'exhausted');
  assert.equal(perm.attempts, 1);
  assert.equal(perm.error.status, 400);
  assert.equal(exhausted.attempts, 3); // 1 initial + 2 retries
  assert.equal(exhausted.error.status, 503);
  scheduler.shutdown();
});

test('deduplicates jobs sharing an idempotencyKey', async () => {
  let execCount = 0;
  const scheduler = new BatchScheduler({
    maxConcurrency: 2,
    handler: async (job) => {
      execCount += 1;
      await sleep(10);
      return { id: job.id, tokensUsed: 25 };
    },
  });

  const p1 = scheduler.submit({ id: 'first', idempotencyKey: 'same-key', estimatedTokens: 25 });
  const p2 = scheduler.submit({ id: 'second', idempotencyKey: 'same-key', estimatedTokens: 25 });

  assert.equal(p1, p2);
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(execCount, 1);
  assert.equal(r1.id, 'first');
  assert.equal(r2.id, 'first');
  assert.equal(scheduler.getStats().deduplicated, 1);
  assert.equal(scheduler.getStats().submitted, 1);
  scheduler.shutdown();
});
