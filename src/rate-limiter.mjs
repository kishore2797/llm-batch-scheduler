/**
 * Error thrown when a single request's token estimate exceeds the configured
 * Tokens-Per-Minute (TPM) window capacity and can never be scheduled.
 */
export class TokenBudgetExceededError extends Error {
  /**
   * @param {number} requestedTokens
   * @param {number} tpmLimit
   */
  constructor(requestedTokens, tpmLimit) {
    super(`Requested ${requestedTokens} tokens exceeds window TPM limit (${tpmLimit})`);
    this.name = 'TokenBudgetExceededError';
    this.code = 'TOKEN_BUDGET_EXCEEDED';
    this.retryable = false;
    this.requestedTokens = requestedTokens;
    this.tpmLimit = tpmLimit;
  }
}

/**
 * Sliding-window rate limiter enforcing both Requests Per Minute (RPM)
 * and Tokens Per Minute (TPM) budgets with O(1) amortized pruning.
 */
export class SlidingWindowRateLimiter {
  /**
   * @param {object} [options]
   * @param {number} [options.rpm=60] Maximum requests per window.
   * @param {number} [options.tpm=100000] Maximum tokens per window.
   * @param {number} [options.windowMs=60000] Sliding window duration in milliseconds.
   * @param {() => number} [options.now] Clock function returning epoch ms.
   */
  constructor({
    rpm = 60,
    tpm = 100_000,
    windowMs = 60_000,
    now = () => Date.now(),
  } = {}) {
    if (!Number.isFinite(rpm) || rpm <= 0) {
      throw new RangeError(`rpm must be a positive finite number, got ${rpm}`);
    }
    if (!Number.isFinite(tpm) || tpm <= 0) {
      throw new RangeError(`tpm must be a positive finite number, got ${tpm}`);
    }
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
      throw new RangeError(`windowMs must be a positive finite number, got ${windowMs}`);
    }

    this.rpm = rpm;
    this.tpm = tpm;
    this.windowMs = windowMs;
    this._now = now;

    /** @type {Array<{ id: number, timestamp: number, tokens: number }>} */
    this._entries = [];
    this._head = 0;
    this._totalTokens = 0;
    this._nextId = 1;
  }

  /**
   * Evict all entries older than `now - windowMs`.
   * @param {number} [now]
   */
  prune(now = this._now()) {
    const cutoff = now - this.windowMs;
    while (this._head < this._entries.length && this._entries[this._head].timestamp <= cutoff) {
      this._totalTokens -= this._entries[this._head].tokens;
      this._head += 1;
    }
    if (this._head > 1024 && this._head * 2 >= this._entries.length) {
      this._entries = this._entries.slice(this._head);
      this._head = 0;
    }
    if (this._head >= this._entries.length) {
      this._entries.length = 0;
      this._head = 0;
      this._totalTokens = 0;
    }
  }

  /**
   * Attempt to reserve capacity for 1 request and `estimatedTokens`.
   * @param {number} [estimatedTokens=0]
   * @returns {{ acquired: true, reservationId: number } | { acquired: false, waitMs: number }}
   */
  tryAcquire(estimatedTokens = 0) {
    if (!Number.isFinite(estimatedTokens) || estimatedTokens < 0) {
      throw new RangeError(`estimatedTokens must be a non-negative finite number, got ${estimatedTokens}`);
    }
    if (estimatedTokens > this.tpm) {
      throw new TokenBudgetExceededError(estimatedTokens, this.tpm);
    }

    const now = this._now();
    this.prune(now);

    const activeRequests = this._entries.length - this._head;
    if (activeRequests + 1 <= this.rpm && this._totalTokens + estimatedTokens <= this.tpm) {
      const reservationId = this._nextId++;
      this._entries.push({ id: reservationId, timestamp: now, tokens: estimatedTokens });
      this._totalTokens += estimatedTokens;
      return { acquired: true, reservationId };
    }

    return {
      acquired: false,
      waitMs: this.msUntilNextSlot(estimatedTokens, now),
    };
  }

  /**
   * Compute milliseconds until the window has room for 1 request + `estimatedTokens`.
   * @param {number} [estimatedTokens=0]
   * @param {number} [now]
   * @returns {number}
   */
  msUntilNextSlot(estimatedTokens = 0, now = this._now()) {
    this.prune(now);
    const activeRequests = this._entries.length - this._head;
    const fitsRpm = activeRequests + 1 <= this.rpm;
    const fitsTpm = this._totalTokens + estimatedTokens <= this.tpm;
    if (fitsRpm && fitsTpm) {
      return 0;
    }

    let rpmWait = 0;
    if (!fitsRpm) {
      // Oldest entry at _head must expire to free 1 request slot.
      const oldest = this._entries[this._head];
      rpmWait = Math.max(1, oldest.timestamp + this.windowMs - now);
    }

    let tpmWait = 0;
    if (!fitsTpm) {
      let remainingTokens = this._totalTokens;
      for (let i = this._head; i < this._entries.length; i += 1) {
        remainingTokens -= this._entries[i].tokens;
        if (remainingTokens + estimatedTokens <= this.tpm) {
          tpmWait = Math.max(1, this._entries[i].timestamp + this.windowMs - now);
          break;
        }
      }
    }

    return Math.max(rpmWait, tpmWait, 1);
  }

  /**
   * Reconcile a reservation's estimated tokens with actual tokens used.
   * @param {number} reservationId
   * @param {number} actualTokens
   * @returns {boolean} True if reservation was still in the active window and updated.
   */
  adjustTokens(reservationId, actualTokens) {
    if (!Number.isFinite(actualTokens) || actualTokens < 0) {
      return false;
    }
    this.prune();
    for (let i = this._head; i < this._entries.length; i += 1) {
      if (this._entries[i].id === reservationId) {
        const delta = actualTokens - this._entries[i].tokens;
        this._entries[i].tokens = actualTokens;
        this._totalTokens += delta;
        return true;
      }
    }
    return false;
  }

  /**
   * Return current sliding-window utilization metrics.
   */
  getUtilization() {
    this.prune();
    const rpmUsed = this._entries.length - this._head;
    const tpmUsed = this._totalTokens;
    return {
      rpmUsed,
      rpmLimit: this.rpm,
      rpmRatio: Number((rpmUsed / this.rpm).toFixed(4)),
      tpmUsed,
      tpmLimit: this.tpm,
      tpmRatio: Number((tpmUsed / this.tpm).toFixed(4)),
      windowMs: this.windowMs,
    };
  }
}
