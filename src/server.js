const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const express = require("express");
const dotenv = require("dotenv");

const projectRoot = path.resolve(__dirname, "..");
dotenv.config({ path: path.join(projectRoot, ".env") });
dotenv.config();

const exportsRouter = require("./routes/exports");
const { closeDb, query } = require("./db");
const { closeQueue } = require("./queue");
const { closeRedisClients, redisCommandClient } = require("./redis");
const { ensureExportsDir } = require("./services/exportService");
const { closeWebSocketServer, initExportWebSocket } = require("./websocket");
const { closeExportWorker, startExportWorker } = require("./workers/exportWorker");

const app = express();
const configuredPort = Number(process.env.PORT || 8080);
const maxPortFallbackAttempts = Number(process.env.PORT_FALLBACK_ATTEMPTS || 10);
const allowPortFallback =
  process.env.ALLOW_PORT_FALLBACK === "true" ||
  (process.env.ALLOW_PORT_FALLBACK !== "false" && !fs.existsSync("/.dockerenv"));

app.use(express.json({ limit: "1mb" }));

app.get("/", (_req, res) => {
  res.sendFile(path.join(projectRoot, "index.html"));
});

app.get("/health", async (_req, res) => {
  try {
    await Promise.all([query("SELECT 1"), redisCommandClient.ping()]);
    res.status(200).json({ status: "ok" });
  } catch (error) {
    res.status(503).json({
      status: "degraded",
      error: "Database or Redis unavailable"
    });
  }
});

app.use("/api/exports", exportsRouter);

app.use((_req, res) => {
  res.status(404).json({ error: "Route not found" });
});

app.use((error, _req, res, _next) => {
  console.error("Unhandled API error:", error);
  res.status(500).json({ error: "Internal server error" });
});

let httpServer;
let wsContext;
let workerContext;
let shuttingDown = false;

async function waitForDependencies(maxAttempts = 20, delayMs = 1500) {
  let lastError;

  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      await Promise.all([query("SELECT 1"), redisCommandClient.ping()]);
      return;
    } catch (error) {
      lastError = error;
      const reason = error && error.message ? error.message : "unknown error";
      console.warn(`Dependency check failed (attempt ${attempt}/${maxAttempts}): ${reason}`);
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }

  throw lastError;
}

async function shutdown(signal) {
  if (shuttingDown) {
    return;
  }

  shuttingDown = true;
  console.log(`Received ${signal}. Starting graceful shutdown...`);

  if (httpServer) {
    await new Promise((resolve) => {
      httpServer.close(() => resolve());
    });
  }

  await Promise.allSettled([
    closeWebSocketServer(wsContext),
    closeExportWorker(workerContext),
    closeQueue(),
    closeRedisClients(),
    closeDb()
  ]);

  process.exit(0);
}

process.on("SIGINT", () => {
  void shutdown("SIGINT");
});

process.on("SIGTERM", () => {
  void shutdown("SIGTERM");
});

async function bootstrap() {
  await waitForDependencies();
  await ensureExportsDir();

  workerContext = startExportWorker();

  httpServer = http.createServer(app);
  wsContext = initExportWebSocket(httpServer);

  let activePort = configuredPort;
  for (let attempt = 0; attempt <= maxPortFallbackAttempts; attempt += 1) {
    try {
      await new Promise((resolve, reject) => {
        const onError = (error) => {
          httpServer.off("listening", onListening);
          reject(error);
        };
        const onListening = () => {
          httpServer.off("error", onError);
          resolve();
        };

        httpServer.once("error", onError);
        httpServer.once("listening", onListening);
        httpServer.listen(activePort);
      });

      console.log(`Server listening on port ${activePort}`);
      return;
    } catch (error) {
      if (
        error.code === "EADDRINUSE" &&
        allowPortFallback &&
        attempt < maxPortFallbackAttempts
      ) {
        const nextPort = activePort + 1;
        console.warn(`Port ${activePort} in use, retrying on port ${nextPort}`);
        activePort = nextPort;
        continue;
      }

      throw error;
    }
  }
}

bootstrap().catch((error) => {
  console.error("Failed to start server:", error);
  process.exit(1);
});
