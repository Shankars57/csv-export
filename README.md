# Real-Time CSV Export System

Production-grade Node.js + Express system for exporting large CSV files in the background with real-time progress updates over WebSockets.

## Stack

- Node.js (latest LTS image in Docker)
- Express
- ws
- pg
- ioredis
- bullmq
- uuid
- Native Node.js streams for CSV writing
- Docker + Docker Compose

## Project Structure

```text
project-root/
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── README.md
├── index.html
├── seeds/
│   └── seed.sql
└── src/
    ├── server.js
    ├── websocket.js
    ├── db.js
    ├── redis.js
    ├── queue.js
    ├── routes/
    │   └── exports.js
    ├── workers/
    │   └── exportWorker.js
    └── services/
        └── exportService.js
```

## What It Does

1. Creates export jobs via `POST /api/exports`.
2. Uses BullMQ for background processing.
3. Streams user rows from PostgreSQL in chunks of `10,000`.
4. Writes CSV with native writable streams (no full dataset in memory).
5. Publishes progress updates to Redis channel `export-progress:<exportId>`.
6. WebSocket endpoint forwards those updates to clients in real-time.
7. Supports job cancellation through WebSocket client messages.

## Database Seeding

`seeds/seed.sql` is mounted into `/docker-entrypoint-initdb.d` and runs automatically on first Postgres initialization.

It creates:
- `users` table
- `export_jobs` table

And inserts `100,000` users with `generate_series`.

## Setup

1. Create env file:

```bash
cp .env.example .env
```

2. Start the full stack:

```bash
docker-compose up --build
```

3. Open:

- App UI: `http://localhost:8080`
- Health check: `http://localhost:8080/health`

## Local App Run (Optional)

If you run Node directly (for example `nodemon server.js` from `src`), make sure:
- Docker `db` and `redis` are running (`docker compose up -d db redis`)
- Root `.env` exists (`cp .env.example .env`)

The app now resolves `.env` from project root automatically even when launched from `src`.

## API Endpoints

- `POST /api/exports`: create export job, enqueue worker job, return `exportId`
- `GET /api/exports`: last 20 export jobs
- `GET /api/exports/:id/download`: download completed CSV
- `GET /health`: health endpoint

## WebSocket

Connect with:

`ws://localhost:8080/ws/exports/:exportId`

Behavior:
- Sends current state immediately on connect.
- Streams progress updates from Redis.
- Heartbeat ping/pong every 30 seconds.
- Accepts cancellation message:

```json
{ "action": "cancel" }
```

## Notes

- `docker-compose.yml` includes healthchecks for all services (`app`, `db`, `redis`).
- `app` waits for `db` and `redis` to become healthy.
- Export files are written to `/usr/src/app/exports` in the container.
