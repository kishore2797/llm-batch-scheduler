import { SlidingWindowRateLimiter } from './rate-limiter.mjs';

export const PRIORITIES = Object.freeze(['high', 'normal', 'low']);

/**
 * Determine whether an error represents a transient condition eligible for retry.
 * @param {unknown} error
 * @returns {boolean}
 */
export function isTransientError(error) {
  if (!error || typeof error !== 'object') {
    return false;
  }
  if (error.retryable === false) {
    return false;
  }
  if (error.retryable === true) {
    return true;
  }

  const status = error.status ?? error.statusCode;
  if (status === 429 || status === 503 || status === 408 || status === 502 || status === 504) {
    return true;
  }

  if (
    error.name === 'TimeoutError' ||
    error.code === 'ETIMEDOUT' ||
    error.code === 'ECONNRESET' ||
    error.code === 'UND_ERR_HEADERS_TIMEOUT'
  ) {
    return true;
  }

  return false;
}

/**
 * Extract Retry-After delay in milliseconds from an error object, if present.
 * Supports `retryAfterMs`, numeric seconds (`retryAfter` / `headers['retry-after']`),
 * or HTTP-date strings.
 * @param {unknown} error
 * @param {() => number} [now]
 * @returns {number}
 */
export function parseRetryAfterMs(error, now = () => Date.now()) {
  if (!error || typeof error !== 'object') {
    return 0;
  }

  if (typeof error.retryAfterMs === 'number' && Number.isFinite(error.retryAfterMs) && error.retryAfterMs >= 0) {
    return error.retryAfterMs;
  }

  let raw = error.retryAfter;
  if (raw === undefined && error.headers) {
    if (typeof error.headers.get === 'function') {
      raw = error.headers.get('retry-after');
    } else {
      raw = error.headers['retry-after'] ?? error.headers['Retry-After'];
    }
  }

  if (raw === undefined || raw === null || raw === '') {
    return 0;
  }

  if (typeof raw === 'number' && Number.isFinite(raw) && raw >= 0) {
    return Math.round(raw * 1000);
  }

  const str = String(raw).trim();
  const asNumber = Number(str);
  if (Number.isFinite(asNumber) && asNumber >= 0) {
    return Math.round(asNumber * 1000);
  }

  const parsedDate = Date.parse(str);
  if (Number.isFinite(parsedDate)) {
    return Math.max(0, parsedDate - now());
  }

  return 0;
}

/**
 * Token-aware async LLM batch queue & scheduler with priority lanes,
 * sliding-window RPM/TPM rate limiting, bounded concurrency, exponential
 * backoff + jitter, Retry-After support, idempotency deduplication, and DLQ.
 */
export class BatchScheduler {
  /**
   * @param {object} options
   * @param {(job: object, context: { attempt: number, signal?: AbortSignal }) => Promise<any>} options.handler
   * @param {number} [options.maxConcurrency=4]
   * @param {number} [options.rpm=60]
   * @param {number} [options.tpm=100000]
   * @param {number} [options.windowMs=60000]
   * @param {number} [options.maxRetries=3]
   * @param {number} [options.baseDelayMs=100]
   * @param {number} [options.maxDelayMs=10000]
   * @param {number} [options.jitterRatio=0.2]
   * @param {number} [options.requestTimeoutMs=0]
   * @param {SlidingWindowRateLimiter} [options.rateLimiter]
   * @param {() => number} [options.now]
   * @param {() => number} [options.random]
   */
  constructor({
    handler,
    maxConcurrency = 4,
    rpm = 60,
    tpm = 100_000,
    windowMs = 60_000,
    maxRetries = 3,
    baseDelayMs = 100,
    maxDelayMs = 10_000,
    jitterRatio = 0.2,
    requestTimeoutMs = 0,
    rateLimiter,
    now = () => Date.now(),
    random = () => Math.random(),
  } = {}) {
    if (typeof handler !== 'function') {
      throw new TypeError('BatchScheduler requires a handler function');
    }
    if (!Number.isInteger(maxConcurrency) || maxConcurrency <= 0) {
      throw new RangeError(`maxConcurrency must be a positive integer, got ${maxConcurrency}`);
    }
    if (!Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new RangeError(`maxRetries must be a non-negative integer, got ${maxRetries}`);
    }

    this._handler = handler;
    this.maxConcurrency = maxConcurrency;
    this.maxRetries = maxRetries;
    this.baseDelayMs = baseDelayMs;
    this.maxDelayMs = maxDelayMs;
    this.jitterRatio = jitterRatio;
    this.requestTimeoutMs = requestTimeoutMs;
    this._now = now;
    this._random = random;

    this.rateLimiter =
      rateLimiter ??
      new SlidingWindowRateLimiter({
        rpm,
        tpm,
        windowMs,
        now,
      });

    /** @type {Record<'high' | 'normal' | 'low', Array<object>>} */
    this._lanes = {
      high: [],
      normal: [],
      low: [],
    };

    this._active = 0;
    this._pendingRetries = 0;
    this._seq = 0;
    this._stopped = false;

    /** @type {Set<ReturnType<typeof setTimeout>>} */
    this._timers = new Set();
    /** @type {ReturnType<typeof setTimeout> | null} */
    this._paceTimer = null;
    this._draining = false;

    /** @type {Map<string, Promise<any>>} */
    this._idempotencyMap = new Map();
    /** @type {Array<object>} */
    this._dlq = [];
    /** @type {Array<() => void>} */
    this._drainWaiters = [];

    this._stats = {
      submitted: 0,
      completed: 0,
      failed: 0,
      retries: 0,
      deduplicated: 0,
      totalTokensUsed: 0,
    };
  }

  /**
   * Submit a single job to the scheduler.
   * @param {object} job
   * @param {string} [job.id]
   * @param {'high' | 'normal' | 'low'} [job.priority='normal']
   * @param {number} [job.estimatedTokens=0]
   * @param {string} [job.idempotencyKey]
   * @param {any} [job.payload]
   * @returns {Promise<{ id: string, status: 'completed', result: any, telemetry: { queued_ms: number, exec_ms: number, attempts: number, tokens_used: number } }>}
   */
  submit(job) {
    if (this._stopped) {
      return Promise.reject(new Error('BatchScheduler has been shut down'));
    }
    if (!job || typeof job !== 'object') {
      return Promise.reject(new TypeError('Job must be an object'));
    }

    const priority = job.priority ?? 'normal';
    if (!PRIORITIES.includes(priority)) {
      return Promise.reject(new RangeError(`Invalid priority "${priority}". Expected one of: ${PRIORITIES.join(', ')}`));
    }

    const estimatedTokens = job.estimatedTokens ?? 0;
    if (!Number.isFinite(estimatedTokens) || estimatedTokens < 0) {
      return Promise.reject(new RangeError(`estimatedTokens must be non-negative, got ${estimatedTokens}`));
    }

    const idempotencyKey = job.idempotencyKey ? String(job.idempotencyKey) : undefined;
    if (idempotencyKey && this._idempotencyMap.has(idempotencyKey)) {
      this._stats.deduplicated += 1;
      return this._idempotencyMap.get(idempotencyKey);
    }

    this._stats.submitted += 1;
    const seq = ++this._seq;
    const id = job.id ? String(job.id) : `job-${seq}`;

    const promise = new Promise((resolve, reject) => {
      const entry = {
        ...job,
        id,
        seq,
        priority,
        estimatedTokens,
        idempotencyKey,
        enqueuedAt: this._now(),
        firstStartedAt: null,
        execMs: 0,
        attempts: 0,
        resolve,
        reject,
      };
      this._lanes[priority].push(entry);
      this._schedulePump();
    });

    if (idempotencyKey) {
      this._idempotencyMap.set(idempotencyKey, promise);
    }

    return promise;
  }

  /**
   * Submit multiple jobs and wait for all of them to settle.
   * @param {Array<object>} jobs
   * @returns {Promise<{ completed: Array<any>, failed: Array<{ id: string, error: Error }>, dlq: Array<object>, stats: object }>}
   */
  async submitBatch(jobs) {
    const settled = await Promise.allSettled(jobs.map((job) => this.submit(job)));
    const completed = [];
    const failed = [];

    for (let i = 0; i < settled.length; i += 1) {
      const item = settled[i];
      if (item.status === 'fulfilled') {
        completed.push(item.value);
      } else {
        failed.push({
          id: jobs[i]?.id ?? `index-${i}`,
          error: item.reason,
        });
      }
    }

    return {
      completed,
      failed,
      dlq: this.getDlq(),
      stats: this.getStats(),
    };
  }

  /**
   * Wait until all queued, active, and retry-pending jobs have finished.
   * @returns {Promise<object>} Current scheduler stats once drained.
   */
  drain() {
    if (this._isIdle()) {
      return Promise.resolve(this.getStats());
    }
    return new Promise((resolve) => {
      this._drainWaiters.push(() => resolve(this.getStats()));
    });
  }

  /**
   * Stop scheduling new work and clear pending timers.
   */
  shutdown() {
    this._stopped = true;
    if (this._paceTimer) {
      clearTimeout(this._paceTimer);
      this._paceTimer = null;
    }
    for (const timer of this._timers) {
      clearTimeout(timer);
    }
    this._timers.clear();

    const shutdownErr = new Error('BatchScheduler shut down before job executed');
    for (const lane of PRIORITIES) {
      while (this._lanes[lane].length > 0) {
        const entry = this._lanes[lane].shift();
        entry.reject(shutdownErr);
      }
    }
    this._notifyDrainIfIdle();
  }

  /**
   * Return a snapshot of scheduler and rate-limiter telemetry.
   */
  getStats() {
    const lanes = {
      high: this._lanes.high.length,
      normal: this._lanes.normal.length,
      low: this._lanes.low.length,
    };
    const queueDepth = lanes.high + lanes.normal + lanes.low;

    return {
      queueDepth,
      lanes,
      active: this._active,
      pendingRetries: this._pendingRetries,
      submitted: this._stats.submitted,
      completed: this._stats.completed,
      failed: this._stats.failed,
      retries: this._stats.retries,
      deduplicated: this._stats.deduplicated,
      dlqCount: this._dlq.length,
      totalTokensUsed: this._stats.totalTokensUsed,
      rateLimit: this.rateLimiter.getUtilization(),
    };
  }

  /**
   * Return a shallow copy of Dead-Letter Queue entries.
   */
  getDlq() {
    return this._dlq.slice();
  }

  _isIdle() {
    const queueDepth = this._lanes.high.length + this._lanes.normal.length + this._lanes.low.length;
    return queueDepth === 0 && this._active === 0 && this._pendingRetries === 0;
  }

  _notifyDrainIfIdle() {
    if (this._isIdle() && this._drainWaiters.length > 0) {
      const waiters = this._drainWaiters.splice(0, this._drainWaiters.length);
      for (const notify of waiters) {
        notify();
      }
    }
  }

  _peekNextEntry() {
    for (const lane of PRIORITIES) {
      if (this._lanes[lane].length > 0) {
        return { lane, entry: this._lanes[lane][0] };
      }
    }
    return null;
  }

  _schedulePump() {
    if (this._stopped || this._draining) {
      return;
    }
    this._draining = true;
    queueMicrotask(() => {
      this._draining = false;
      this._pump();
    });
  }

  _schedulePaceRetry(waitMs) {
    if (this._stopped || this._paceTimer) {
      return;
    }
    this._paceTimer = setTimeout(() => {
      this._paceTimer = null;
      this._pump();
    }, Math.max(1, waitMs));
  }

  _pump() {
    if (this._stopped) {
      return;
    }

    while (this._active < this.maxConcurrency) {
      const next = this._peekNextEntry();
      if (!next) {
        break;
      }

      const { lane, entry } = next;
      let acquisition;
      try {
        acquisition = this.rateLimiter.tryAcquire(entry.estimatedTokens);
      } catch (err) {
        // Non-retryable budget error (e.g. estimatedTokens > window TPM)
        this._lanes[lane].shift();
        this._sendToDlq(entry, err);
        continue;
      }

      if (!acquisition.acquired) {
        this._schedulePaceRetry(acquisition.waitMs);
        break;
      }

      this._lanes[lane].shift();
      this._active += 1;
      void this._executeEntry(entry, acquisition.reservationId);
    }

    this._notifyDrainIfIdle();
  }

  async _executeEntry(entry, reservationId) {
    entry.attempts += 1;
    const attemptStart = this._now();
    if (entry.firstStartedAt === null) {
      entry.firstStartedAt = attemptStart;
    }

    try {
      const result = await this._invokeWithTimeout(entry);
      const attemptEnd = this._now();
      entry.execMs += Math.max(0, attemptEnd - attemptStart);

      const tokensUsed = this._extractTokensUsed(result, entry.estimatedTokens);
      this.rateLimiter.adjustTokens(reservationId, tokensUsed);

      const telemetry = {
        queued_ms: Math.max(0, entry.firstStartedAt - entry.enqueuedAt),
        exec_ms: entry.execMs,
        attempts: entry.attempts,
        tokens_used: tokensUsed,
      };

      this._stats.completed += 1;
      this._stats.totalTokensUsed += tokensUsed;
      this._active -= 1;

      entry.resolve({
        id: entry.id,
        status: 'completed',
        result,
        telemetry,
      });

      this._pump();
    } catch (error) {
      const attemptEnd = this._now();
      entry.execMs += Math.max(0, attemptEnd - attemptStart);
      this._active -= 1;

      const canRetry = !this._stopped && entry.attempts <= this.maxRetries && isTransientError(error);
      if (canRetry) {
        this._stats.retries += 1;
        this._pendingRetries += 1;
        const delayMs = this._computeBackoffMs(entry.attempts, error);
        const timer = setTimeout(() => {
          this._timers.delete(timer);
          this._pendingRetries -= 1;
          if (!this._stopped) {
            this._lanes[entry.priority].push(entry);
            this._pump();
          }
        }, delayMs);
        this._timers.add(timer);
      } else {
        this._sendToDlq(entry, error);
        this._pump();
      }
    }
  }

  async _invokeWithTimeout(entry) {
    const timeoutMs = entry.timeoutMs ?? this.requestTimeoutMs;
    if (!timeoutMs || timeoutMs <= 0) {
      return this._handler(entry, { attempt: entry.attempts });
    }

    const controller = new AbortController();
    let timer;
    try {
      const timeoutPromise = new Promise((_, reject) => {
        timer = setTimeout(() => {
          const timeoutErr = new Error(`Job ${entry.id} timed out after ${timeoutMs}ms`);
          timeoutErr.name = 'TimeoutError';
          timeoutErr.code = 'ETIMEDOUT';
          controller.abort(timeoutErr);
          reject(timeoutErr);
        }, timeoutMs);
      });
      return await Promise.race([
        this._handler(entry, { attempt: entry.attempts, signal: controller.signal }),
        timeoutPromise,
      ]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }
  }

  _extractTokensUsed(result, fallbackTokens) {
    if (result && typeof result === 'object') {
      if (typeof result.tokens_used === 'number' && Number.isFinite(result.tokens_used)) {
        return result.tokens_used;
      }
      if (typeof result.tokensUsed === 'number' && Number.isFinite(result.tokensUsed)) {
        return result.tokensUsed;
      }
      if (result.usage && typeof result.usage.totalTokens === 'number' && Number.isFinite(result.usage.totalTokens)) {
        return result.usage.totalTokens;
      }
      if (result.usage && typeof result.usage.total_tokens === 'number' && Number.isFinite(result.usage.total_tokens)) {
        return result.usage.total_tokens;
      }
    }
    return fallbackTokens;
  }

  _computeBackoffMs(attempt, error) {
    const exp = Math.min(this.maxDelayMs, this.baseDelayMs * (2 ** (attempt - 1)));
    const jitter = this.jitterRatio > 0 ? Math.floor(exp * this.jitterRatio * this._random()) : 0;
    const retryAfterMs = parseRetryAfterMs(error, this._now);
    return Math.max(exp + jitter, retryAfterMs);
  }

  _sendToDlq(entry, error) {
    const telemetry = {
      queued_ms: entry.firstStartedAt === null ? Math.max(0, this._now() - entry.enqueuedAt) : Math.max(0, entry.firstStartedAt - entry.enqueuedAt),
      exec_ms: entry.execMs,
      attempts: entry.attempts,
      tokens_used: 0,
    };

    const dlqEntry = {
      id: entry.id,
      idempotencyKey: entry.idempotencyKey ?? null,
      priority: entry.priority,
      estimatedTokens: entry.estimatedTokens,
      payload: entry.payload ?? null,
      attempts: entry.attempts,
      error: {
        name: error?.name ?? 'Error',
        message: error?.message ?? String(error),
        status: error?.status ?? error?.statusCode ?? null,
        code: error?.code ?? null,
      },
      failedAt: new Date(this._now()).toISOString(),
      telemetry,
    };

    this._dlq.push(dlqEntry);
    this._stats.failed += 1;

    const outError = error instanceof Error ? error : new Error(String(error));
    outError.dlqEntry = dlqEntry;
    outError.telemetry = telemetry;
    entry.reject(outError);
  }
}
