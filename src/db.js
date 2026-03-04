const { Pool } = require("pg");
const fs = require("node:fs");

function runningInDocker() {
  return fs.existsSync("/.dockerenv");
}

function resolveHost(host) {
  if (!runningInDocker() && host === "db") {
    return "127.0.0.1";
  }
  return host;
}

function createDbConfig() {
  const databaseUrl = process.env.DATABASE_URL;

  if (typeof databaseUrl === "string" && databaseUrl.trim().length > 0) {
    try {
      const parsed = new URL(databaseUrl);
      parsed.hostname = resolveHost(parsed.hostname);

      if (typeof parsed.password !== "string" || parsed.password.length === 0) {
        parsed.password = String(process.env.POSTGRES_PASSWORD ?? "postgres");
      }

      return { connectionString: parsed.toString() };
    } catch (_error) {
      // Fall through to discrete config if DATABASE_URL is malformed.
    }
  }

  return {
    host: resolveHost(process.env.POSTGRES_HOST || "127.0.0.1"),
    port: Number(process.env.POSTGRES_PORT || 5432),
    user: process.env.POSTGRES_USER || "postgres",
    password: String(process.env.POSTGRES_PASSWORD ?? "postgres"),
    database: process.env.POSTGRES_DB || "exports_db"
  };
}

const pool = new Pool({
  ...createDbConfig(),
  max: Number(process.env.DB_POOL_SIZE || 20),
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000
});

pool.on("error", (error) => {
  console.error("Unexpected PostgreSQL pool error:", error);
});

async function query(text, params = []) {
  return pool.query(text, params);
}

async function withTransaction(workFn) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await workFn(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

async function closeDb() {
  await pool.end();
}

module.exports = {
  pool,
  query,
  withTransaction,
  closeDb
};
