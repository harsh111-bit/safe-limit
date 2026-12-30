// A minimal Express app protected by safe-limit.
//   npm i express pg @harsh_chaudhary/safe-limit
import express from 'express';
import pg from 'pg';
import { createLimiter, rateLimit } from '@harsh_chaudhary/safe-limit';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const limiter = createLimiter({ pool, limit: 5, windowMs: 60_000 });
await limiter.migrate();

const app = express();

// 5 requests per minute per signed-in user; retries with the same Idempotency-Key count once.
app.post(
  '/api/feedback',
  rateLimit(limiter, { key: (req) => `feedback:${req.headers['x-user-id'] ?? req.ip}` }),
  (_req, res) => res.json({ ok: true }),
);

// Clear out old rows once an hour.
setInterval(() => limiter.cleanup().catch(console.error), 60 * 60 * 1000);

app.listen(3000, () => console.log('listening on :3000'));
