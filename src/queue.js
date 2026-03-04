const { Queue } = require("bullmq");
const { createRedisConnection } = require("./redis");

const queueName = process.env.QUEUE_NAME || "csv-export-jobs";
const queueConnection = createRedisConnection();

const exportQueue = new Queue(queueName, {
  connection: queueConnection,
  defaultJobOptions: {
    attempts: 1,
    removeOnComplete: 100,
    removeOnFail: 500
  }
});

async function enqueueExportJob(exportId) {
  return exportQueue.add(
    "users-csv-export",
    { exportId },
    {
      jobId: exportId
    }
  );
}

async function removeExportJobIfWaiting(exportId) {
  const job = await exportQueue.getJob(exportId);
  if (!job) {
    return null;
  }

  const state = await job.getState();
  if (["waiting", "delayed", "prioritized"].includes(state)) {
    await job.remove();
  }

  return state;
}

async function closeQueue() {
  await exportQueue.close();
  queueConnection.disconnect();
}

module.exports = {
  exportQueue,
  queueName,
  enqueueExportJob,
  removeExportJobIfWaiting,
  closeQueue
};
