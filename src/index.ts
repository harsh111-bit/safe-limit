import type { Pool } from 'pg';

export interface LimiterOptions {
  /** A node-postgres Pool. safe-limit borrows one connection per call. */
  pool: Pool;
  /** Maximum total cost allowed per key inside the window. */
  limit: number;
  /** Sliding window length in milliseconds. */
  windowMs: number;
  /** Table name. Letters, digits and underscores only. Default: safe_limit_events */
  table?: string;
}

export interface ConsumeOptions {
  /**
   * Retries that carry the same idempotency key are answered from the first
   * accepted attempt and never use up quota a second time.
   */
  idempotencyKey?: string;
  /** How much quota this call uses. Default 1. */
  cost?: number;
}

export interface Decision {
  allowed: boolean;
  limit: number;
  /** Quota left in the current window after this call. */
  remaining: number;
  /** Milliseconds until the oldest counted request leaves the window. */
  resetMs: number;
  /** When denied: milliseconds to wait before this call could succeed. 0 when allowed. */
  retryAfterMs: number;
  /** True when this answer was replayed from an earlier call with the same idempotency key. */
  replayed: boolean;
}

export interface Limiter {
  /** Creates the table and indexes if they do not exist. Safe to run on every start. */
  migrate(): Promise<void>;
  /** Checks the limit and, if allowed, records the call. Race-free across processes. */
  consume(key: string, options?: ConsumeOptions): Promise<Decision>;
  /** Reads the current state without recording anything. */
  peek(key: string): Promise<Omit<Decision, 'replayed' | 'allowed'>>;
  /** Forgets every recorded call for a key. */
  reset(key: string): Promise<void>;
  /** Deletes rows that have left the window for every key. Returns rows deleted. */
  cleanup(): Promise<number>;
}

const TABLE_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;

export function createLimiter(options: LimiterOptions): Limiter {
  const { pool, limit, windowMs } = options;
  const table = options.table ?? 'safe_limit_events';

  if (!pool) throw new TypeError('safe-limit: `pool` is required');
  if (!Number.isInteger(limit) || limit < 1) throw new RangeError('safe-limit: `limit` must be a positive integer');
  if (!Number.isFinite(windowMs) || windowMs <= 0) throw new RangeError('safe-limit: `windowMs` must be a positive number');
  if (!TABLE_NAME.test(table)) throw new TypeError('safe-limit: `table` may contain only letters, digits and underscores');

  const t = `"${table}"`;
  const windowSecs = windowMs / 1000;
  // Every key gets its own lock id, namespaced by table so two limiters never block each other.
  const lockSql = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`;
  const lockId = (key: string) => `safe-limit:${table}:${key}`;

  const usageSql = `
    SELECT COALESCE(SUM(cost), 0)::int AS used,
           COALESCE(
             EXTRACT(EPOCH FROM (MIN(at) + make_interval(secs => $2) - clock_timestamp())) * 1000,
             0
           )::float8 AS reset_ms
      FROM ${t}
     WHERE key = $1 AND at > clock_timestamp() - make_interval(secs => $2)`;

  async function usage(client: { query: Pool['query'] }, key: string) {
    const { rows } = await client.query(usageSql, [key, windowSecs]);
    return { used: Number(rows[0].used), resetMs: Math.max(0, Math.ceil(Number(rows[0].reset_ms))) };
  }

  // Time until enough old requests have left the window for `cost` more to fit.
  async function retryAfter(client: { query: Pool['query'] }, key: string, cost: number, used: number) {
    const mustFree = used + cost - limit;
    const { rows } = await client.query(
      `SELECT EXTRACT(EPOCH FROM (at + make_interval(secs => $2) - clock_timestamp())) * 1000 AS ms
         FROM (
           SELECT at, SUM(cost) OVER (ORDER BY at, id) AS freed
             FROM ${t}
            WHERE key = $1 AND at > clock_timestamp() - make_interval(secs => $2)
         ) w
        WHERE freed >= $3
        ORDER BY at
        LIMIT 1`,
      [key, windowSecs, mustFree],
    );
    return rows.length ? Math.max(0, Math.ceil(Number(rows[0].ms))) : windowMs;
  }

  return {
    async migrate() {
      await pool.query(`
        CREATE TABLE IF NOT EXISTS ${t} (
          id              bigserial PRIMARY KEY,
          key             text        NOT NULL,
          cost            integer     NOT NULL DEFAULT 1 CHECK (cost > 0),
          idempotency_key text,
          at              timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        CREATE INDEX IF NOT EXISTS "${table}_key_at_idx" ON ${t} (key, at);
        CREATE INDEX IF NOT EXISTS "${table}_idem_idx" ON ${t} (key, idempotency_key)
          WHERE idempotency_key IS NOT NULL;
      `);
    },

    async consume(key, opts = {}) {
      const cost = opts.cost ?? 1;
      if (typeof key !== 'string' || key.length === 0) throw new TypeError('safe-limit: key must be a non-empty string');
      if (!Number.isInteger(cost) || cost < 1) throw new RangeError('safe-limit: `cost` must be a positive integer');

      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        // Serialises callers for this key only. Released automatically at COMMIT or ROLLBACK,
        // so a crashed process can never leave a key locked.
        await client.query(lockSql, [lockId(key)]);

        if (opts.idempotencyKey) {
          const seen = await client.query(
            `SELECT 1 FROM ${t}
              WHERE key = $1 AND idempotency_key = $2
                AND at > clock_timestamp() - make_interval(secs => $3)
              LIMIT 1`,
            [key, opts.idempotencyKey, windowSecs],
          );
          if (seen.rowCount) {
            const { used, resetMs } = await usage(client, key);
            await client.query('COMMIT');
            return { allowed: true, limit, remaining: Math.max(0, limit - used), resetMs, retryAfterMs: 0, replayed: true };
          }
        }

        const { used } = await usage(client, key);
        if (used + cost > limit) {
          const retryAfterMs = cost > limit ? windowMs : await retryAfter(client, key, cost, used);
          const { resetMs } = await usage(client, key);
          await client.query('COMMIT');
          return { allowed: false, limit, remaining: Math.max(0, limit - used), resetMs, retryAfterMs, replayed: false };
        }

        await client.query(`INSERT INTO ${t} (key, cost, idempotency_key) VALUES ($1, $2, $3)`, [
          key,
          cost,
          opts.idempotencyKey ?? null,
        ]);
        const after = await usage(client, key);
        await client.query('COMMIT');
        return {
          allowed: true,
          limit,
          remaining: Math.max(0, limit - after.used),
          resetMs: after.resetMs,
          retryAfterMs: 0,
          replayed: false,
        };
      } catch (err) {
        await client.query('ROLLBACK').catch(() => {});
        throw err;
      } finally {
        client.release();
      }
    },

    async peek(key) {
      const { used, resetMs } = await usage(pool, key);
      return { limit, remaining: Math.max(0, limit - used), resetMs, retryAfterMs: used >= limit ? resetMs : 0 };
    },

    async reset(key) {
      await pool.query(`DELETE FROM ${t} WHERE key = $1`, [key]);
    },

    async cleanup() {
      const res = await pool.query(`DELETE FROM ${t} WHERE at <= clock_timestamp() - make_interval(secs => $1)`, [
        windowSecs,
      ]);
      return res.rowCount ?? 0;
    },
  };
}

/* ------------------------------------------------------------------ */
/* Express / Connect middleware (no dependency on express itself)      */
/* ------------------------------------------------------------------ */

interface MinimalRequest {
  ip?: string;
  headers: Record<string, string | string[] | undefined>;
}
interface MinimalResponse {
  setHeader(name: string, value: string | number): unknown;
  status(code: number): MinimalResponse;
  json(body: unknown): unknown;
}

export interface MiddlewareOptions<Req extends MinimalRequest> {
  /** Which bucket a request belongs to. Default: the client IP. */
  key?: (req: Req) => string;
  /** Header that carries the idempotency key. Default: "idempotency-key". Set to false to ignore. */
  idempotencyHeader?: string | false;
}

export function rateLimit<Req extends MinimalRequest>(limiter: Limiter, options: MiddlewareOptions<Req> = {}) {
  const keyOf = options.key ?? ((req: Req) => req.ip ?? 'unknown');
  const header = options.idempotencyHeader === undefined ? 'idempotency-key' : options.idempotencyHeader;

  return async (req: Req, res: MinimalResponse, next: (err?: unknown) => void) => {
    try {
      const raw = header ? req.headers[header.toLowerCase()] : undefined;
      const idempotencyKey = Array.isArray(raw) ? raw[0] : raw;
      const d = await limiter.consume(keyOf(req), { idempotencyKey });

      res.setHeader('RateLimit-Limit', d.limit);
      res.setHeader('RateLimit-Remaining', d.remaining);
      res.setHeader('RateLimit-Reset', Math.ceil(d.resetMs / 1000));
      if (d.replayed) res.setHeader('Idempotent-Replayed', 'true');

      if (!d.allowed) {
        res.setHeader('Retry-After', Math.ceil(d.retryAfterMs / 1000));
        res.status(429).json({ error: 'Too many requests', retryAfterMs: d.retryAfterMs });
        return;
      }
      next();
    } catch (err) {
      next(err);
    }
  };
}
