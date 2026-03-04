const fs = require("node:fs");
const path = require("node:path");
const { finished } = require("node:stream/promises");
const { Worker } = require("bullmq");
const { query } = require("../db");
const { queueName } = require("../queue");
const { createRedisConnection } = require("../redis");
const {
  ensureExportsDir,
  getExportJobStatus,
  markExportCompleted,
  markExportFailed,
  publishExportMessage,
  updateExportJobProgress
} = require("../services/exportService");

const chunkSize = Number(process.env.CHUNK_SIZE || 10_000);
const cancelCheckEveryRows = 100;
const eventLoopYieldEveryRows = 250;

function escapeCsvValue(value) {
  if (value === null || value === undefined) {
    return "";
  }

  const str = String(value);
  if (/[",\n\r]/.test(str)) {
    return `"${str.replace(/"/g, "\"\"")}"`;
  }
  return str;
}

function toCsvRow(row) {
  return [
    row.id,
    escapeCsvValue(row.name),
    escapeCsvValue(row.email),
    escapeCsvValue(new Date(row.created_at).toISOString())
  ].join(",");
}

async function writeLine(stream, line) {
  if (stream.write(`${line}\n`)) {
    return;
  }

  await new Promise((resolve, reject) => {
    const onDrain = () => {
      cleanup();
      resolve();
    };
    const onError = (error) => {
      cleanup();
      reject(error);
    };
    const cleanup = () => {
      stream.off("drain", onDrain);
      stream.off("error", onError);
    };

    stream.on("drain", onDrain);
    stream.on("error", onError);
  });
}

async function processExport(job) {
  const { exportId } = job.data;
  const startedAt = Date.now();
  let totalRows = 0;
  let processedRows = 0;
  let cancelled = false;
  let csvPath = null;
  let outputStream = null;

  try {
    const currentStatus = await getExportJobStatus(exportId);
    if (currentStatus === "cancelled") {
      await publishExportMessage(exportId, {
        type: "status",
        status: "cancelled",
        progress: 0,
        processedRows: 0,
        totalRows: 0
      });
      return { status: "cancelled" };
    }

    await updateExportJobProgress(exportId, 0, "processing");
    await publishExportMessage(exportId, {
      type: "status",
      status: "processing",
      progress: 0,
      processedRows: 0,
      totalRows: 0,
      speedRowsPerSec: 0,
      etaSeconds: null
    });

    const totalResult = await query("SELECT COUNT(*)::int AS total FROM users");
    totalRows = totalResult.rows[0].total;

    const exportsDir = await ensureExportsDir();
    csvPath = path.join(exportsDir, `${exportId}.csv`);
    outputStream = fs.createWriteStream(csvPath, { encoding: "utf8", flags: "w" });

    await writeLine(outputStream, "id,name,email,created_at");

    let lastId = 0;

    while (true) {
      const status = await getExportJobStatus(exportId);
      if (status === "cancelled") {
        cancelled = true;
        break;
      }

      const chunkResult = await query(
        `
          SELECT id, name, email, created_at
          FROM users
          WHERE id > $1
          ORDER BY id ASC
          LIMIT $2
        `,
        [lastId, chunkSize]
      );
      const rows = chunkResult.rows;

      if (rows.length === 0) {
        break;
      }

      let rowsUntilCancelCheck = cancelCheckEveryRows;
      let rowsUntilYield = eventLoopYieldEveryRows;
      for (const row of rows) {
        await writeLine(outputStream, toCsvRow(row));
        processedRows += 1;
        rowsUntilCancelCheck -= 1;
        rowsUntilYield -= 1;

        if (rowsUntilYield === 0) {
          rowsUntilYield = eventLoopYieldEveryRows;
          // Keep the event loop responsive so cancel messages are not starved.
          await new Promise((resolve) => setImmediate(resolve));
        }

        if (rowsUntilCancelCheck === 0) {
          rowsUntilCancelCheck = cancelCheckEveryRows;
          const loopStatus = await getExportJobStatus(exportId);
          if (loopStatus === "cancelled") {
            cancelled = true;
            break;
          }
        }
      }

      if (cancelled) {
        break;
      }

      lastId = rows[rows.length - 1].id;

      const progress = totalRows === 0 ? 100 : Math.min(99, Math.floor((processedRows / totalRows) * 100));
      const elapsedSeconds = Math.max((Date.now() - startedAt) / 1000, 1);
      const speedRowsPerSec = Number((processedRows / elapsedSeconds).toFixed(2));
      const etaSeconds =
        speedRowsPerSec > 0 ? Math.ceil((totalRows - processedRows) / speedRowsPerSec) : null;

      await updateExportJobProgress(exportId, progress, "processing");
      await job.updateProgress(progress);

      await publishExportMessage(exportId, {
        type: "progress",
        status: "processing",
        progress,
        processedRows,
        totalRows,
        speedRowsPerSec,
        etaSeconds
      });
    }

    outputStream.end();
    await finished(outputStream);

    if (cancelled) {
      await fs.promises.rm(csvPath, { force: true });

      const progress = totalRows === 0 ? 0 : Math.floor((processedRows / totalRows) * 100);
      await updateExportJobProgress(exportId, progress, "cancelled");

      await publishExportMessage(exportId, {
        type: "status",
        status: "cancelled",
        progress,
        processedRows,
        totalRows
      });

      return { status: "cancelled" };
    }

    await markExportCompleted(exportId, csvPath);
    await publishExportMessage(exportId, {
      type: "status",
      status: "completed",
      progress: 100,
      processedRows: totalRows,
      totalRows,
      speedRowsPerSec: null,
      etaSeconds: 0,
      downloadUrl: `/api/exports/${exportId}/download`
    });

    return { status: "completed" };
  } catch (error) {
    if (outputStream && !outputStream.destroyed) {
      outputStream.destroy();
    }

    if (csvPath) {
      await fs.promises.rm(csvPath, { force: true }).catch(() => undefined);
    }

    await markExportFailed(exportId);
    await publishExportMessage(exportId, {
      type: "status",
      status: "failed",
      error: error.message
    });

    throw error;
  }
}

function startExportWorker() {
  const workerConnection = createRedisConnection();
  const worker = new Worker(queueName, processExport, {
    connection: workerConnection,
    concurrency: Number(process.env.EXPORT_WORKER_CONCURRENCY || 1)
  });

  worker.on("completed", (job) => {
    console.log(`Export worker completed job ${job.id}`);
  });

  worker.on("failed", (job, error) => {
    const jobId = job ? job.id : "unknown";
    console.error(`Export worker failed job ${jobId}:`, error);
  });

  worker.on("error", (error) => {
    console.error("Export worker runtime error:", error);
  });

  return { worker, workerConnection };
}

async function closeExportWorker(workerContext) {
  if (!workerContext) {
    return;
  }

  await workerContext.worker.close();
  workerContext.workerConnection.disconnect();
}

module.exports = {
  startExportWorker,
  closeExportWorker
};
