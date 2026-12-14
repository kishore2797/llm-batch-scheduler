#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { BatchScheduler } from './scheduler.mjs';
import { processJsonlFile } from './batch.mjs';

/**
 * Run a simulated 20-request multi-priority batch with injected 429s,
 * a permanent 400 failure, and idempotency deduplication.
 */
export async function runDemo() {
  const startedAt = Date.now();
  const attemptCounts = new Map();

  const scheduler = new BatchScheduler({
    maxConcurrency: 4,
    rpm: 30,
    tpm: 25_000,
    windowMs: 2_000,
    maxRetries: 3,
    baseDelayMs: 25,
    maxDelayMs: 250,
    jitterRatio: 0.1,
    handler: async (job) => {
      const attempt = (attemptCounts.get(job.id) ?? 0) + 1;
      attemptCounts.set(job.id, attempt);

      await sleep(10 + (job.estimatedTokens % 15));

      // Inject permanent 400 error on job-19 to demonstrate DLQ routing
      if (job.payload?.forcePermanentError) {
        const err = new Error('Invalid prompt schema (400 Bad Request)');
        err.status = 400;
        throw err;
      }

      // Inject transient 429 with Retry-After on selected jobs
      if (job.payload?.inject429Attempts && attempt <= job.payload.inject429Attempts) {
        const err = new Error(`Rate limit exceeded on attempt ${attempt}`);
        err.status = 429;
        err.headers = { 'retry-after': '0.04' };
        throw err;
      }

      return {
        model: 'demo-llm-v1',
        text: `Processed ${job.id} (${job.priority})`,
        tokensUsed: job.estimatedTokens + 12,
      };
    },
  });

  const priorities = ['low', 'normal', 'high'];
  const jobs = Array.from({ length: 20 }, (_, i) => {
    const idx = i + 1;
    const priority = priorities[i % priorities.length];
    return {
      id: `req-${String(idx).padStart(2, '0')}`,
      priority,
      estimatedTokens: 300 + (i % 5) * 150,
      idempotencyKey: idx === 5 ? 'idem-shared-key' : idx === 15 ? 'idem-shared-key' : `idem-${idx}`,
      payload: {
        prompt: `Summarize batch item #${idx}`,
        inject429Attempts: idx === 3 || idx === 7 || idx === 12 ? 2 : 0,
        forcePermanentError: idx === 19,
      },
    };
  });

  console.log('=== llm-batch-scheduler demo ===');
  console.log(`Submitting ${jobs.length} jobs (high/normal/low priorities, 429 injections, 1 permanent failure, 1 duplicate key)...\n`);

  const { completed, failed, dlq, stats } = await scheduler.submitBatch(jobs);
  const elapsedMs = Math.max(1, Date.now() - startedAt);
  const avgQueuedMs =
    completed.length > 0
      ? (completed.reduce((sum, r) => sum + r.telemetry.queued_ms, 0) / completed.length).toFixed(1)
      : '0.0';
  const avgExecMs =
    completed.length > 0
      ? (completed.reduce((sum, r) => sum + r.telemetry.exec_ms, 0) / completed.length).toFixed(1)
      : '0.0';

  console.log('--- Summary ---');
  console.log(`Elapsed time      : ${elapsedMs} ms`);
  console.log(`Submitted (unique): ${stats.submitted} (deduplicated: ${stats.deduplicated})`);
  console.log(`Completed         : ${completed.length}`);
  console.log(`Failed / DLQ      : ${failed.length} (dlqCount: ${dlq.length})`);
  console.log(`Retries performed : ${stats.retries}`);
  console.log(`Total tokens used : ${stats.totalTokensUsed}`);
  console.log(`Throughput        : ${((completed.length / elapsedMs) * 1000).toFixed(2)} req/s`);
  console.log(`Avg queued_ms     : ${avgQueuedMs} ms`);
  console.log(`Avg exec_ms       : ${avgExecMs} ms`);

  if (dlq.length > 0) {
    console.log('\n--- Dead-Letter Queue ---');
    for (const entry of dlq) {
      console.log(`  [${entry.id}] priority=${entry.priority} attempts=${entry.attempts} error="${entry.error.message}"`);
    }
  }

  scheduler.shutdown();
  return { completed, failed, dlq, stats, elapsedMs };
}

async function runFile(filePath, values) {
  const scheduler = new BatchScheduler({
    maxConcurrency: Number(values.concurrency ?? 4),
    rpm: Number(values.rpm ?? 60),
    tpm: Number(values.tpm ?? 100_000),
    handler: async (job) => {
      await sleep(5);
      return {
        ok: true,
        id: job.id,
        tokensUsed: job.estimatedTokens ?? 0,
      };
    },
  });

  const result = await processJsonlFile({
    inputPath: filePath,
    scheduler,
    outputPath: values.out,
    dlqPath: values.dlq,
  });

  console.log(
    JSON.stringify(
      {
        totalLines: result.totalLines,
        completed: result.completed.length,
        failed: result.failed.length,
        dlqCount: result.dlq.length,
        stats: result.stats,
      },
      null,
      2,
    ),
  );
  scheduler.shutdown();
}

function printHelp() {
  console.log(`llm-batch-scheduler CLI

Usage:
  node src/cli.mjs demo
  node src/cli.mjs run <input.jsonl> [--rpm 60] [--tpm 100000] [--concurrency 4] [--out out.jsonl] [--dlq dlq.jsonl]
  node src/cli.mjs help
`);
}

async function main() {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      rpm: { type: 'string' },
      tpm: { type: 'string' },
      concurrency: { type: 'string' },
      out: { type: 'string' },
      dlq: { type: 'string' },
      help: { type: 'boolean', short: 'h' },
    },
  });

  const command = positionals[0];
  if (values.help || !command || command === 'help') {
    printHelp();
    return;
  }

  if (command === 'demo') {
    await runDemo();
    return;
  }

  if (command === 'run') {
    const filePath = positionals[1];
    if (!filePath) {
      console.error('Error: missing <input.jsonl> path');
      process.exitCode = 1;
      return;
    }
    await runFile(filePath, values);
    return;
  }

  console.error(`Unknown command: ${command}`);
  printHelp();
  process.exitCode = 1;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((err) => {
    console.error(err);
    process.exitCode = 1;
  });
}
