const { WebSocketServer } = require("ws");
const { createRedisSubscriber } = require("./redis");
const { cancelExportJob, getExportJobById } = require("./services/exportService");

const websocketPathPattern = /^\/ws\/exports\/([0-9a-fA-F-]{36})$/;
const heartbeatMs = Number(process.env.WS_HEARTBEAT_MS || 30_000);

function buildSnapshotPayload(job) {
  return {
    type: "snapshot",
    exportId: job.id,
    status: job.status,
    progress: job.progress,
    createdAt: job.createdAt,
    updatedAt: job.updatedAt,
    downloadUrl: job.status === "completed" ? `/api/exports/${job.id}/download` : null
  };
}

function initExportWebSocket(httpServer) {
  const wss = new WebSocketServer({ noServer: true });

  httpServer.on("upgrade", (request, socket, head) => {
    let pathname;
    try {
      pathname = new URL(request.url, "http://localhost").pathname;
    } catch (_error) {
      socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      socket.destroy();
      return;
    }

    const match = websocketPathPattern.exec(pathname);
    if (!match) {
      socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
      socket.destroy();
      return;
    }

    request.exportId = match[1];

    wss.handleUpgrade(request, socket, head, (ws) => {
      wss.emit("connection", ws, request);
    });
  });

  wss.on("connection", async (ws, request) => {
    const exportId = request.exportId;
    const channel = `export-progress:${exportId}`;
    const subscriber = createRedisSubscriber();
    let cleanedUp = false;

    const sendJson = (payload) => {
      if (ws.readyState === ws.OPEN) {
        ws.send(JSON.stringify(payload));
      }
    };

    const cleanup = async () => {
      if (cleanedUp) {
        return;
      }
      cleanedUp = true;

      clearInterval(heartbeatInterval);
      subscriber.removeAllListeners("message");

      try {
        await subscriber.unsubscribe(channel);
      } catch (_error) {
        // no-op
      }

      try {
        await subscriber.quit();
      } catch (_error) {
        subscriber.disconnect();
      }
    };

    ws.on("message", (rawMessage) => {
      Promise.resolve().then(async () => {
        let payload;
        try {
          payload = JSON.parse(rawMessage.toString());
        } catch (_error) {
          sendJson({
            type: "error",
            error: "Invalid JSON message"
          });
          return;
        }

        if (payload.action === "cancel") {
          const result = await cancelExportJob(exportId);
          if (!result) {
            sendJson({
              type: "error",
              error: "Export job not found"
            });
            return;
          }

          sendJson({
            type: "ack",
            action: "cancel",
            exportId,
            status: result.status,
            progress: result.progress
          });
          return;
        }

        sendJson({
          type: "error",
          error: "Unsupported action"
        });
      }).catch((error) => {
        sendJson({
          type: "error",
          error: "Failed to process WebSocket message"
        });
        console.error("WebSocket message handling error:", error);
      });
    });

    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
    });

    const heartbeatInterval = setInterval(() => {
      if (!ws.isAlive) {
        ws.terminate();
        return;
      }

      ws.isAlive = false;
      ws.ping();
    }, heartbeatMs);

    subscriber.on("message", (incomingChannel, message) => {
      if (incomingChannel === channel && ws.readyState === ws.OPEN) {
        ws.send(message);
      }
    });

    try {
      const currentJob = await getExportJobById(exportId);
      if (!currentJob) {
        sendJson({
          type: "error",
          error: "Export job not found"
        });
        ws.close(1008, "Export not found");
        await cleanup();
        return;
      }

      sendJson(buildSnapshotPayload(currentJob));
      await subscriber.subscribe(channel);
    } catch (error) {
      sendJson({
        type: "error",
        error: "Failed to initialize WebSocket subscription"
      });
      ws.close(1011, "WebSocket initialization error");
      await cleanup();
      return;
    }

    ws.on("close", () => {
      void cleanup();
    });

    ws.on("error", (error) => {
      console.error("WebSocket connection error:", error);
      void cleanup();
    });
  });

  return { wss };
}

async function closeWebSocketServer(wsContext) {
  if (!wsContext || !wsContext.wss) {
    return;
  }

  await new Promise((resolve) => {
    wsContext.wss.close(() => resolve());
  });
}

module.exports = {
  initExportWebSocket,
  closeWebSocketServer
};
