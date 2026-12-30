import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createLimiter, rateLimit, type Limiter } from '../src/index.js';
import { createNaiveLimiter } from './naive.js';
import { freshTable, makePool, sleep } from './helpers.js';

const pool = makePool(50);
const tables: string[] = [];

async function setup(limit: number, windowMs: number) {
  const table = freshTable();
  tables.push(table);
  const limiter = createLimiter({ pool, limit, windowMs, table });
  await limiter.migrate();
  return { limiter, table };
}

afterAll(async () => {
  for (const t of tables) await pool.query(`DROP TABLE IF EXISTS "${t}"`);
  await pool.end();
});

describe('basic limiting', () => {
  it('allows up to the limit, then denies', async () => {
    const { limiter } = await setup(3, 60_000);
    const results = [];
    for (let i = 0; i < 5; i++) results.push(await limiter.consume('user:1'));
    expect(results.map((r) => r.allowed)).toEqual([true, true, true, false, false]);
    expect(results.map((r) => r.remaining)).toEqual([2, 1, 0, 0, 0]);
  });

  it('keeps keys independent', async () => {
    const { limiter } = await setup(1, 60_000);
    expect((await limiter.consume('a')).allowed).toBe(true);
    expect((await limiter.consume('b')).allowed).toBe(true);
    expect((await limiter.consume('a')).allowed).toBe(false);
  });

  it('frees quota as the window slides', async () => {
    const { limiter } = await setup(2, 400);
    await limiter.consume('k');
    await limiter.consume('k');
    const denied = await limiter.consume('k');
    expect(denied.allowed).toBe(false);
    expect(denied.retryAfterMs).toBeGreaterThan(0);
    expect(denied.retryAfterMs).toBeLessThanOrEqual(400);
    await sleep(denied.retryAfterMs + 50);
    expect((await limiter.consume('k')).allowed).toBe(true);
  });

  it('supports weighted cost', async () => {
    const { limiter } = await setup(10, 60_000);
    expect((await limiter.consume('k', { cost: 7 })).remaining).toBe(3);
    expect((await limiter.consume('k', { cost: 4 })).allowed).toBe(false);
    expect((await limiter.consume('k', { cost: 3 })).allowed).toBe(true);
  });

  it('peek, reset and cleanup', async () => {
    const { limiter } = await setup(2, 300);
    await limiter.consume('k');
    expect((await limiter.peek('k')).remaining).toBe(1);
    await limiter.reset('k');
    expect((await limiter.peek('k')).remaining).toBe(2);
    await limiter.consume('k');
    await sleep(350);
    expect(await limiter.cleanup()).toBe(1);
  });

  it('rejects bad options', () => {
    expect(() => createLimiter({ pool, limit: 0, windowMs: 1000 })).toThrow();
    expect(() => createLimiter({ pool, limit: 1, windowMs: 1000, table: 'x; drop table y' })).toThrow();
  });
});

describe('concurrency: the reason this library exists', () => {
  const LIMIT = 5;
  const REQUESTS = 100;

  it(`admits exactly ${LIMIT} of ${REQUESTS} simultaneous requests`, async () => {
    const { limiter } = await setup(LIMIT, 60_000);
    const results = await Promise.all(Array.from({ length: REQUESTS }, () => limiter.consume('burst')));
    expect(results.filter((r) => r.allowed)).toHaveLength(LIMIT);
  });

  it('stays exact across several separate limiter instances (like several servers)', async () => {
    const { table } = await setup(LIMIT, 60_000);
    const pools = Array.from({ length: 4 }, () => makePool(15));
    const instances: Limiter[] = pools.map((p) => createLimiter({ pool: p, limit: LIMIT, windowMs: 60_000, table }));
    try {
      const results = await Promise.all(
        Array.from({ length: REQUESTS }, (_, i) => instances[i % instances.length].consume('shared')),
      );
      expect(results.filter((r) => r.allowed)).toHaveLength(LIMIT);
    } finally {
      await Promise.all(pools.map((p) => p.end()));
    }
  });

  it('the naive check-then-write limiter lets extra requests through under the same load', async () => {
    const { table } = await setup(LIMIT, 60_000);
    const naive = createNaiveLimiter(pool, LIMIT, 60_000, table, 5);
    const results = await Promise.all(Array.from({ length: REQUESTS }, () => naive.consume('burst')));
    const admitted = results.filter(Boolean).length;
    console.log(`naive limiter admitted ${admitted} of ${REQUESTS} (limit ${LIMIT})`);
    expect(admitted).toBeGreaterThan(LIMIT);
  });
});

describe('idempotency keys', () => {
  it('a retried request is answered once and uses quota once', async () => {
    const { limiter } = await setup(3, 60_000);
    const first = await limiter.consume('pay', { idempotencyKey: 'order-42' });
    const retry = await limiter.consume('pay', { idempotencyKey: 'order-42' });
    expect(first).toMatchObject({ allowed: true, replayed: false, remaining: 2 });
    expect(retry).toMatchObject({ allowed: true, replayed: true, remaining: 2 });
  });

  it('20 simultaneous double-clicks with one key count as one', async () => {
    const { limiter } = await setup(3, 60_000);
    const results = await Promise.all(
      Array.from({ length: 20 }, () => limiter.consume('pay', { idempotencyKey: 'click-1' })),
    );
    expect(results.filter((r) => !r.replayed)).toHaveLength(1);
    expect(results.every((r) => r.allowed)).toBe(true);
    expect((await limiter.peek('pay')).remaining).toBe(2);
  });
});

describe('express middleware', () => {
  function fakeRes() {
    const headers: Record<string, unknown> = {};
    const res = {
      statusCode: 200,
      body: undefined as unknown,
      headers,
      setHeader(n: string, v: unknown) { headers[n] = v; return res; },
      status(c: number) { res.statusCode = c; return res; },
      json(b: unknown) { res.body = b; return res; },
    };
    return res;
  }

  it('sets RateLimit headers and returns 429 with Retry-After', async () => {
    const { limiter } = await setup(1, 60_000);
    const mw = rateLimit(limiter);
    const req = { ip: '1.2.3.4', headers: {} };

    const ok = fakeRes();
    let nextCalls = 0;
    await mw(req, ok, () => nextCalls++);
    expect(nextCalls).toBe(1);
    expect(ok.headers['RateLimit-Remaining']).toBe(0);

    const blocked = fakeRes();
    await mw(req, blocked, () => nextCalls++);
    expect(nextCalls).toBe(1);
    expect(blocked.statusCode).toBe(429);
    expect(Number(blocked.headers['Retry-After'])).toBeGreaterThan(0);
  });

  it('honours the Idempotency-Key header', async () => {
    const { limiter } = await setup(1, 60_000);
    const mw = rateLimit(limiter);
    const req = { ip: '5.6.7.8', headers: { 'idempotency-key': 'abc' } };
    let nextCalls = 0;
    await mw(req, fakeRes(), () => nextCalls++);
    const second = fakeRes();
    await mw(req, second, () => nextCalls++);
    expect(nextCalls).toBe(2);
    expect(second.headers['Idempotent-Replayed']).toBe('true');
  });
});
