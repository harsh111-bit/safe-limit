import pg from 'pg';

export const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://postgres@localhost:5433/postgres';

export function makePool(max = 50) {
  return new pg.Pool({ connectionString: DATABASE_URL, max });
}

let n = 0;
/** A fresh table name per test so tests never share state. */
export const freshTable = () => `sl_test_${process.pid}_${Date.now()}_${n++}`;

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
