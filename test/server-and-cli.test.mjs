import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { BatchScheduler } from '../src/scheduler.mjs';
import { createObservabilityServer } from '../src/server.mjs';
import { parseJsonl, processJsonlFile } from '../src/batch.mjs';

const execFileAsync = promisify(execFile);

test('HTTP observability server exposes /health, /stats, /dlq, and 404', async () => {
  const scheduler = new BatchScheduler({
    maxConcurrency: 2,
    rpm: 20,
    tpm: 10_000,
    handler: async (job) => {
      if (job.id === 'bad') {
        const err = new Error('Invalid input');
        err.status = 400;
        throw err;
      }
      return { ok: true, tokensUsed: 15 };
    },
  });

  await scheduler.submitBatch([
    { id: 'good', estimatedTokens: 15 },
    { id: 'bad', estimatedTokens: 15 },
  ]);

  const obs = createObservabilityServer(scheduler, { port: 0 });
  const { url } = await obs.start();

  try {
    const healthRes = await fetch(`${url}/health`);
    assert.equal(healthRes.status, 200);
    const health = await healthRes.json();
    assert.equal(health.status, 'ok');
    assert.equal(health.active, 0);
    assert.equal(health.queueDepth, 0);

    const statsRes = await fetch(`${url}/stats`);
    assert.equal(statsRes.status, 200);
    const stats = await statsRes.json();
    assert.equal(stats.completed, 1);
    assert.equal(stats.failed, 1);
    assert.equal(stats.dlqCount, 1);
    assert.equal(stats.rateLimit.rpmLimit, 20);
    assert.equal(stats.rateLimit.tpmLimit, 10_000);

    const dlqRes = await fetch(`${url}/dlq`);
    assert.equal(dlqRes.status, 200);
    const dlq = await dlqRes.json();
    assert.equal(dlq.count, 1);
    assert.equal(dlq.items[0].id, 'bad');

    const notFound = await fetch(`${url}/unknown`);
    assert.equal(notFound.status, 404);
  } finally {
    await obs.close();
    scheduler.shutdown();
  }
});

test('processJsonlFile processes JSONL batch and writes output and DLQ files', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'llm-batch-test-'));
  const inputPath = join(dir, 'in.jsonl');
  const outputPath = join(dir, 'out.jsonl');
  const dlqPath = join(dir, 'dlq.jsonl');

  try {
    const lines = [
      JSON.stringify({ id: 'j1', priority: 'high', estimatedTokens: 20 }),
      '',
      JSON.stringify({ id: 'j2', priority: 'low', estimatedTokens: 30, payload: { fail: true } }),
    ].join('\n');
    await writeFile(inputPath, lines, 'utf8');

    assert.equal(parseJsonl(lines).length, 2);

    const scheduler = new BatchScheduler({
      maxConcurrency: 2,
      handler: async (job) => {
        if (job.payload?.fail) {
          const err = new Error('Permanent failure');
          err.status = 422;
          throw err;
        }
        return { text: 'ok', tokensUsed: job.estimatedTokens };
      },
    });

    const summary = await processJsonlFile({ inputPath, scheduler, outputPath, dlqPath });
    assert.equal(summary.totalLines, 2);
    assert.equal(summary.completed.length, 1);
    assert.equal(summary.dlq.length, 1);

    const outContent = await readFile(outputPath, 'utf8');
    const dlqContent = await readFile(dlqPath, 'utf8');
    assert.equal(parseJsonl(outContent).length, 1);
    assert.equal(parseJsonl(dlqContent).length, 1);

    scheduler.shutdown();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('CLI demo smoke test runs 20-request batch and prints summary', async () => {
  const { stdout } = await execFileAsync(process.execPath, ['src/cli.mjs', 'demo'], {
    cwd: new URL('..', import.meta.url),
  });

  assert.match(stdout, /llm-batch-scheduler demo/);
  assert.match(stdout, /Completed\s+:\s+19/);
  assert.match(stdout, /Failed \/ DLQ\s+:\s+1/);
  assert.match(stdout, /Dead-Letter Queue/);
});
