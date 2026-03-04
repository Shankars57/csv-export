const fs = require("node:fs/promises");
const express = require("express");
const {
  createExportJob,
  getExportJobById,
  listRecentExportJobs
} = require("../services/exportService");

const router = express.Router();

function asyncHandler(handler) {
  return function wrappedHandler(req, res, next) {
    Promise.resolve(handler(req, res, next)).catch(next);
  };
}

router.post(
  "/",
  asyncHandler(async (_req, res) => {
    const exportId = await createExportJob();
    res.status(202).json({ exportId });
  })
);

router.get(
  "/",
  asyncHandler(async (_req, res) => {
    const jobs = await listRecentExportJobs(20);
    res.status(200).json({ jobs });
  })
);

router.get(
  "/:id/download",
  asyncHandler(async (req, res) => {
    const exportJob = await getExportJobById(req.params.id);
    if (!exportJob) {
      res.status(404).json({ error: "Export job not found" });
      return;
    }

    if (exportJob.status !== "completed" || !exportJob.filePath) {
      res.status(409).json({ error: "Export is not completed yet" });
      return;
    }

    try {
      await fs.access(exportJob.filePath);
    } catch (_error) {
      res.status(410).json({ error: "Export file is no longer available" });
      return;
    }

    res.download(exportJob.filePath, `users-export-${exportJob.id}.csv`);
  })
);

module.exports = router;
