const fs = require("node:fs/promises");
const path = require("node:path");
const { v4: uuidv4 } = require("uuid");
const { query, withTransaction } = require("../db");
const { enqueueExportJob, removeExportJobIfWaiting } = require("../queue");
const { redisPublisher } = require("../redis");

function mapJobRow(row) {
  if (!row) {
    return null;
  }

  return {
    id: row.id,
    status: row.status,
    progress: Number(row.progress),
    filePath: row.file_path,
    createdAt: row.created_at ? row.created_at.toISOString() : null,
    updatedAt: row.updated_at ? row.updated_at.toISOString() : null
  };
}

async function publishExportMessage(exportId, payload) {
  const channel = `export-progress:${exportId}`;
  const message = JSON.stringify({
    exportId,
    ...payload,
    publishedAt: new Date().toISOString()
  });
  await redisPublisher.publish(channel, message);
}

async function ensureExportsDir() {
  const exportsDir =
    process.env.EXPORTS_DIR || path.resolve(__dirname, "..", "..", "exports");
  await fs.mkdir(exportsDir, { recursive: true });
  return exportsDir;
}

async function createExportJob() {
  const exportId = uuidv4();

  await withTransaction(async (client) => {
    await client.query(
      `
        INSERT INTO export_jobs (id, status, progress, file_path)
        VALUES ($1, 'queued', 0, NULL)
      `,
      [exportId]
    );
  });

  try {
    await enqueueExportJob(exportId);
  } catch (error) {
    await query(
      `
        UPDATE export_jobs
        SET status = 'failed'
        WHERE id = $1
      `,
      [exportId]
    );

    await publishExportMessage(exportId, {
      type: "status",
      status: "failed",
      progress: 0,
      error: "Failed to enqueue export job"
    });

    throw error;
  }

  await publishExportMessage(exportId, {
    type: "status",
    status: "queued",
    progress: 0
  });

  return exportId;
}

async function listRecentExportJobs(limit = 20) {
  const result = await query(
    `
      SELECT id, status, progress, file_path, created_at, updated_at
      FROM export_jobs
      ORDER BY created_at DESC
      LIMIT $1
    `,
    [limit]
  );

  return result.rows.map(mapJobRow);
}

async function getExportJobById(exportId) {
  const result = await query(
    `
      SELECT id, status, progress, file_path, created_at, updated_at
      FROM export_jobs
      WHERE id = $1
    `,
    [exportId]
  );

  return mapJobRow(result.rows[0]);
}

async function getExportJobStatus(exportId) {
  const result = await query("SELECT status FROM export_jobs WHERE id = $1", [exportId]);

  if (result.rowCount === 0) {
    return null;
  }

  return result.rows[0].status;
}

async function updateExportJobProgress(exportId, progress, status = "processing") {
  await query(
    `
      UPDATE export_jobs
      SET status = $2, progress = $3
      WHERE id = $1
    `,
    [exportId, status, progress]
  );
}

async function markExportCompleted(exportId, filePath) {
  await query(
    `
      UPDATE export_jobs
      SET status = 'completed', progress = 100, file_path = $2
      WHERE id = $1
    `,
    [exportId, filePath]
  );
}

async function markExportFailed(exportId) {
  await query(
    `
      UPDATE export_jobs
      SET status = 'failed'
      WHERE id = $1
    `,
    [exportId]
  );
}

async function cancelExportJob(exportId) {
  const result = await query(
    `
      UPDATE export_jobs
      SET status = 'cancelled'
      WHERE id = $1
        AND status IN ('queued', 'processing')
      RETURNING id, status, progress, file_path, created_at, updated_at
    `,
    [exportId]
  );

  if (result.rowCount === 0) {
    return getExportJobById(exportId);
  }

  await removeExportJobIfWaiting(exportId);

  const cancelledJob = mapJobRow(result.rows[0]);

  await publishExportMessage(exportId, {
    type: "status",
    status: "cancelled",
    progress: cancelledJob.progress
  });

  return cancelledJob;
}

module.exports = {
  createExportJob,
  listRecentExportJobs,
  getExportJobById,
  getExportJobStatus,
  updateExportJobProgress,
  markExportCompleted,
  markExportFailed,
  cancelExportJob,
  publishExportMessage,
  ensureExportsDir
};
