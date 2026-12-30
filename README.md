# safe-limit

[![CI](https://github.com/harsh111-bit/safe-limit/actions/workflows/ci.yml/badge.svg)](https://github.com/harsh111-bit/safe-limit/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/@harsh_chaudhary/safe-limit.svg)](https://www.npmjs.com/package/@harsh_chaudhary/safe-limit)
[![license](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Race-free rate limiting and idempotency keys for Node.js on PostgreSQL. No Redis needed.**

Most hand-rolled limiters read "how many requests so far?" and then write a new row. When requests arrive at the same moment, they all read the same old count, and they all get in.

safe-limit makes the check and the write happen as one step per key, so a limit of 5 means 5, even with 100 simultaneous requests coming from several servers.

**[Live demo and results →](https://harsh111-bit.github.io/safe-limit/)**

## The bug, measured

100 simultaneous requests against a limit of 5, on PostgreSQL 16, with 10 runs per row:

| Limiter | Requests admitted per run |
| --- | --- |
| Naive check-then-write | **97–100** |
| Naive, with 5 ms of app work between check and write | **100** |
| **safe-limit** | **5, every run** |

You can reproduce these numbers yourself with `npm run race-demo`. The test suite also checks this on every push.

## Install

```bash
npm install @harsh_chaudhary/safe-limit pg
```

## Use

```ts
import pg from 'pg';
import { createLimiter } from '@harsh_chaudhary/safe-limit';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const limiter = createLimiter({ pool, limit: 5, windowMs: 60_000 });
await limiter.migrate(); // creates one table; safe to run on every start

const d = await limiter.consume(`feedback:${userId}`, { idempotencyKey: requestId });
if (!d.allowed) {
  // d.retryAfterMs tells the client exactly how long to wait
}
```

### Express middleware

```ts
import { rateLimit } from '@harsh_chaudhary/safe-limit';

app.post(
  '/api/feedback',
  rateLimit(limiter, { key: (req) => `feedback:${req.user?.id ?? req.ip}` }),
  handler,
);
```

The middleware:
- sets the `RateLimit-Limit`, `RateLimit-Remaining` and `RateLimit-Reset` headers;
- replies `429` with a `Retry-After` header when the limit is hit;
- reads the `Idempotency-Key` header, so a retried or double-clicked request counts only once.

A complete app is in [`examples/express-app.ts`](examples/express-app.ts).

## API

| Call | What it does |
| --- | --- |
| `createLimiter({ pool, limit, windowMs, table? })` | Creates a limiter. `table` defaults to `safe_limit_events`. |
| `limiter.migrate()` | Creates the table and indexes if they don't already exist. |
| `limiter.consume(key, { idempotencyKey?, cost? })` | Checks the limit and records the request. Returns `{ allowed, remaining, limit, resetMs, retryAfterMs, replayed }`. |
| `limiter.peek(key)` | Reads the current state without recording anything. |
| `limiter.reset(key)` | Clears a key's history. |
| `limiter.cleanup()` | Deletes rows that have left the window. Run it on a timer. |

## How it works

Each `consume` call runs one short transaction:

1. `pg_advisory_xact_lock(hash(key))` lines up callers **for this key only**. Other keys are never blocked.
2. If an idempotency key was sent and has already been seen in the window, it returns the earlier answer.
3. It adds up the cost already used in the sliding window, using the database clock.
4. If the new request fits, it inserts a row. Then it commits, which releases the lock.

## Decisions and trade-offs

- **Why an advisory lock rather than `SERIALIZABLE`?** Serializable isolation would also prevent the race, but under a burst most transactions fail with serialization errors and need retry loops. A per-key lock simply makes callers wait their turn, so there is no retry code and the outcome is always predictable.
- **Why a transaction-scoped lock?** `pg_advisory_xact_lock` is released at COMMIT or ROLLBACK. A crashed process or a dropped connection can't leave a key locked forever.
- **Why the database clock?** Using `clock_timestamp()` means every server agrees on the time, even if their own clocks drift.
- **Why a sliding log rather than a fixed-window counter?** A fixed window lets up to 2× the limit through around the boundary (5 requests at 0:59 and 5 more at 1:00). The log gives exact sliding windows and supports weighted `cost`. The price is one row per accepted request, which `cleanup()` keeps bounded.
- **Why PostgreSQL rather than Redis?** Many apps already have PostgreSQL and no Redis. For limits that protect writes (feedback forms, payments, sign-ups, OTP sends), correctness matters more than raw speed.
- **Cost:** callers for the *same key* are served one at a time. In the benchmark above, a burst of 100 requests on one key cleared in about 170 ms. For very hot keys at thousands of requests per second, use Redis or an in-memory limiter in front of this one.

## Develop

```bash
docker run -d -p 5433:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16
npm install
npm test                 # 14 tests against real PostgreSQL
npm run race-demo        # reproduce the table above
```

Set `DATABASE_URL` to point at any other database.

## License

MIT © Harsh Chaudhary
