import { createReadStream } from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';

/**
 * Parse JSONL text into an array of job objects, skipping blank lines.
 * @param {string} jsonlText
 * @returns {Array<object>}
 */
export function parseJsonl(jsonlText) {
  const jobs = [];
  const lines = jsonlText.split(/\r?\n/);
  for (let i = 0; i < lines.length; i += 1) {
    const trimmed = lines[i].trim();
    if (!trimmed) {
      continue;
    }
    try {
      jobs.push(JSON.parse(trimmed));
    } catch (err) {
      throw new SyntaxError(`Invalid JSON on line ${i + 1}: ${err.message}`);
    }
  }
  return jobs;
}

/**
 * Stream and execute a JSONL batch file through a BatchScheduler.
 * @param {object} options
 * @param {string} options.inputPath Path to input `.jsonl` file.
 * @param {import('./scheduler.mjs').BatchScheduler} options.scheduler
 * @param {string} [options.outputPath] Optional path to write completed results as JSONL.
 * @param {string} [options.dlqPath] Optional path to write DLQ entries as JSONL.
 * @returns {Promise<{ totalLines: number, completed: Array<any>, failed: Array<any>, dlq: Array<object>, stats: object }>}
 */
export async function processJsonlFile({ inputPath, scheduler, outputPath, dlqPath }) {
  const jobs = [];
  const rl = createInterface({
    input: createReadStream(inputPath, { encoding: 'utf8' }),
    crlfDelay: Infinity,
  });

  let lineNumber = 0;
  for await (const line of rl) {
    lineNumber += 1;
    const trimmed = line.trim();
    if (!trimmed) {
      continue;
    }
    try {
      jobs.push(JSON.parse(trimmed));
    } catch (err) {
      throw new SyntaxError(`Invalid JSON in ${inputPath} at line ${lineNumber}: ${err.message}`);
    }
  }

  const batchResult = await scheduler.submitBatch(jobs);

  if (outputPath) {
    const outLines = batchResult.completed.map((item) => JSON.stringify(item)).join('\n');
    await writeFile(outputPath, outLines ? `${outLines}\n` : '', 'utf8');
  }

  if (dlqPath) {
    const dlqLines = batchResult.dlq.map((item) => JSON.stringify(item)).join('\n');
    await writeFile(dlqPath, dlqLines ? `${dlqLines}\n` : '', 'utf8');
  }

  return {
    totalLines: jobs.length,
    ...batchResult,
  };
}
