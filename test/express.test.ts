import express from 'express';
import request from 'supertest';
import { afterAll, describe, expect, it } from 'vitest';
import { createLimiter, rateLimit } from '../src/index.js';
import { freshTable, makePool } from './helpers.js';

const pool = makePool(30);
const table = freshTable();

afterAll(async () => {
  await pool.query(`DROP TABLE IF EXISTS "${table}"`);
  await pool.end();
});

describe('real Express app over HTTP', () => {
  it('returns 429 after the limit, even for a simultaneous burst', async () => {
    const limiter = createLimiter({ pool, limit: 3, windowMs: 60_000, table });
    await limiter.migrate();
    const app = express();
    app.post('/api/feedback', rateLimit(limiter, { key: () => 'one-user' }), (_req, res) => res.json({ ok: true }));

    const responses = await Promise.all(Array.from({ length: 30 }, () => request(app).post('/api/feedback')));
    const codes = responses.map((r) => r.status);
    expect(codes.filter((c) => c === 200)).toHaveLength(3);
    expect(codes.filter((c) => c === 429)).toHaveLength(27);
    const blocked = responses.find((r) => r.status === 429)!;
    expect(Number(blocked.headers['retry-after'])).toBeGreaterThan(0);
    expect(blocked.headers['ratelimit-limit']).toBe('3');
  });
});
