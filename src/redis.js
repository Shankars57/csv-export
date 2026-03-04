const IORedis = require("ioredis");
const fs = require("node:fs");

function runningInDocker() {
  return fs.existsSync("/.dockerenv");
}

function resolveRedisUrl() {
  const rawUrl = process.env.REDIS_URL || "redis://127.0.0.1:6379";

  try {
    const parsed = new URL(rawUrl);
    if (!runningInDocker() && parsed.hostname === "redis") {
      parsed.hostname = "127.0.0.1";
    }
    return parsed.toString();
  } catch (_error) {
    return rawUrl;
  }
}

const redisUrl = resolveRedisUrl();
const redisOptions = {
  maxRetriesPerRequest: null,
  enableReadyCheck: true
};

const redisCommandClient = new IORedis(redisUrl, redisOptions);
const redisPublisher = new IORedis(redisUrl, redisOptions);

redisCommandClient.on("error", (error) => {
  console.error("Redis command client error:", error);
});

redisPublisher.on("error", (error) => {
  console.error("Redis publisher error:", error);
});

function createRedisConnection() {
  const connection = new IORedis(redisUrl, redisOptions);
  connection.on("error", (error) => {
    console.error("Redis connection error:", error);
  });
  return connection;
}

function createRedisSubscriber() {
  return createRedisConnection();
}

async function closeClient(client) {
  if (!client || client.status === "end") {
    return;
  }

  try {
    await client.quit();
  } catch (_error) {
    client.disconnect();
  }
}

async function closeRedisClients() {
  await Promise.allSettled([closeClient(redisCommandClient), closeClient(redisPublisher)]);
}

module.exports = {
  redisCommandClient,
  redisPublisher,
  createRedisConnection,
  createRedisSubscriber,
  closeRedisClients
};
