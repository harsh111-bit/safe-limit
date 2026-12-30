/**
 * Fires bursts of simultaneous requests at both limiters and prints what got through.
 *   DATABASE_URL=postgres://... npm run race-demo
 * Pass --json to print machine-readable results (used for the demo page).
 */
import pg from 'pg';
import { createLimiter } from '../src/index.js';
import { createNaiveLimiter } from '../test/naive.js';

const url = process.env.DATABASE_URL ?? 'postgres://postgres@localhost:5433/postgres';
const LIMIT = 5;
const REQUESTS = 100;
const RUNS = 10;
const json = process.argv.includes('--json');

async function main() {
  const pool = new pg.Pool({ connectionString: url, max: 50 });
  const table = `sl_demo_${Date.now()}`;
  const safe = createLimiter({ pool, limit: LIMIT, windowMs: 60_000, table });
  await safe.migrate();

  const scenarios = [
    { name: 'naive, no work between check and write', run: (k: string) => createNaiveLimiter(pool, LIMIT, 60_000, table, 0).consume(k) },
    { name: 'naive, 5 ms of app work between check and write', run: (k: string) => createNaiveLimiter(pool, LIMIT, 60_000, table, 5).consume(k) },
    { name: 'safe-limit', run: async (k: string) => (await safe.consume(k)).allowed },
  ];

  const out: { scenario: string; admitted: number[]; avgMs: number }[] = [];
  for (const s of scenarios) {
    const admitted: number[] = [];
    let ms = 0;
    for (let r = 0; r < RUNS; r++) {
      const key = `${s.name}:${r}`;
      const t0 = performance.now();
      const res = await Promise.all(Array.from({ length: REQUESTS }, () => s.run(key)));
      ms += performance.now() - t0;
      admitted.push(res.filter(Boolean).length);
    }
    out.push({ scenario: s.name, admitted, avgMs: Math.round(ms / RUNS) });
  }

  await pool.query(`DROP TABLE "${table}"`);
  await pool.end();

  if (json) {
    console.log(JSON.stringify({ limit: LIMIT, requests: REQUESTS, runs: RUNS, results: out, recordedAt: new Date().toISOString(), node: process.version }, null, 2));
    return;
  }
  console.log(`${REQUESTS} simultaneous requests, limit ${LIMIT}, ${RUNS} runs each\n`);
  for (const o of out) {
    console.log(`${o.scenario.padEnd(52)} admitted: ${o.admitted.join(', ')}  (avg burst ${o.avgMs} ms)`);
  }
}

main().catch((e) => { console.error(e); process.exit(1); });
