import type { Pool } from 'pg';

/**
 * The common "check, then write" limiter, kept here only to show the bug that
 * safe-limit fixes. Two requests can both read "4 used" before either writes,
 * so both get in. `appWorkMs` stands in for the real work (auth, parsing,
 * a cache lookup) that usually sits between the read and the write.
 */
export function createNaiveLimiter(pool: Pool, limit: number, windowMs: number, table: string, appWorkMs = 0) {
  return {
    async consume(key: string): Promise<boolean> {
      const { rows } = await pool.query(
        `SELECT COUNT(*)::int AS used FROM "${table}"
          WHERE key = $1 AND at > clock_timestamp() - make_interval(secs => $2)`,
        [key, windowMs / 1000],
      );
      if (rows[0].used >= limit) return false;
      if (appWorkMs) await new Promise((r) => setTimeout(r, appWorkMs));
      await pool.query(`INSERT INTO "${table}" (key) VALUES ($1)`, [key]);
      return true;
    },
  };
}
