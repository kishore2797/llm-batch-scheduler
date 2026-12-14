import test from 'node:test';
import assert from 'node:assert/strict';
import { SlidingWindowRateLimiter, TokenBudgetExceededError } from '../src/rate-limiter.mjs';

test('enforces RPM limit and evicts expired entries after windowMs', () => {
  let now = 1_000;
  const limiter = new SlidingWindowRateLimiter({
    rpm: 2,
    tpm: 10_000,
    windowMs: 1_000,
    now: () => now,
  });

  assert.equal(limiter.tryAcquire(100).acquired, true);
  now += 200;
  assert.equal(limiter.tryAcquire(100).acquired, true);

  const blocked = limiter.tryAcquire(100);
  assert.equal(blocked.acquired, false);
  assert.equal(blocked.waitMs, 800);

  // Advance just enough for the first entry (at t=1000) to expire at t=2000
  now = 2_000;
  assert.equal(limiter.tryAcquire(100).acquired, true);
  assert.equal(limiter.getUtilization().rpmUsed, 2);
});

test('enforces TPM limit and computes waitMs until enough tokens expire', () => {
  let now = 5_000;
  const limiter = new SlidingWindowRateLimiter({
    rpm: 100,
    tpm: 1_000,
    windowMs: 1_000,
    now: () => now,
  });

  assert.equal(limiter.tryAcquire(600).acquired, true);
  now += 300;
  assert.equal(limiter.tryAcquire(300).acquired, true);

  // Remaining TPM is 100; requesting 500 must wait until first (600-token) entry expires at 6000
  const blocked = limiter.tryAcquire(500);
  assert.equal(blocked.acquired, false);
  assert.equal(blocked.waitMs, 700);

  now = 6_000;
  assert.equal(limiter.tryAcquire(500).acquired, true);
  assert.equal(limiter.getUtilization().tpmUsed, 800);
});

test('adjustTokens reconciles estimated tokens with actual tokens used', () => {
  let now = 10_000;
  const limiter = new SlidingWindowRateLimiter({
    rpm: 10,
    tpm: 1_000,
    windowMs: 60_000,
    now: () => now,
  });

  const acq = limiter.tryAcquire(400);
  assert.equal(acq.acquired, true);
  assert.equal(limiter.getUtilization().tpmUsed, 400);

  const adjusted = limiter.adjustTokens(acq.reservationId, 250);
  assert.equal(adjusted, true);
  assert.equal(limiter.getUtilization().tpmUsed, 250);
});

test('throws TokenBudgetExceededError when single request exceeds TPM limit', () => {
  const limiter = new SlidingWindowRateLimiter({ rpm: 10, tpm: 500 });
  assert.throws(() => limiter.tryAcquire(501), TokenBudgetExceededError);
});
