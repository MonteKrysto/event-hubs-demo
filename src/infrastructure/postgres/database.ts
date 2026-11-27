import pg from "pg";
import { errorMessage } from "../../shared/errors.js";
export type DatabaseOptions = {
  connectionString?: string;
  schema?: string;
  max?: number;
};
export type Queryable = Pick<pg.PoolClient, "query">;
export class Database {
  readonly schema: string;
  readonly pool: pg.Pool;
  constructor({
    connectionString = process.env.DATABASE_URL,
    schema = process.env.DB_SCHEMA || "public",
    max = 8,
  }: DatabaseOptions = {}) {
    if (!/^[a-z_][a-z0-9_]*$/.test(schema))
      throw new Error("Invalid PostgreSQL schema name");
    this.schema = schema;
    this.pool = new pg.Pool({
      connectionString,
      options: `-c search_path=${schema}`,
      max,
      connectionTimeoutMillis: 5000,
    });
    this.pool.on("error", (error) =>
      console.error("PostgreSQL connection:", errorMessage(error)),
    );
  }
  async transaction<T>(
    work: (client: pg.PoolClient) => Promise<T>,
    begin = "BEGIN",
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query(begin);
      const result = await work(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }
  async initialize(sql: string, lock: string): Promise<void> {
    await this.transaction(async (client) => {
      await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [lock]);
      await client.query(`CREATE SCHEMA IF NOT EXISTS "${this.schema}"`);
      await client.query(sql);
    });
  }
  close(): Promise<void> {
    return this.pool.end();
  }
}
