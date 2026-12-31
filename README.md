# Redis BullMQ Workflow

A production-ready, Dockerized **parent–child workflow** example built with **Redis 7**, **BullMQ**, **TypeScript**, and **Express**.

Two child jobs run in parallel on `order-steps`, and a parent job on `order-workflow` automatically executes once both succeed:

```mermaid
flowchart LR
    Client["HTTP Client"] --> API["api container (Express :3000)"]
    API -->|"REDIS_HOST=redis:6379"| Redis[("redis container (Redis 7 + AOF)")]
    API -->|"FlowProducer.add()"| Redis
    Redis -->|"order-steps"| W["workers container (BullMQ)"]
    W -->|"validate-payment + reserve-inventory (parallel)"| Redis
    Redis -->|"both complete -> finalize-order"| W
    W -->|"job.getChildrenValues() & result"| Redis
```

## Features

- **Full Docker Compose stack**: `redis`, `api`, and `workers` orchestrated on an isolated bridge network
- **Internal-only Redis**: not exposed publicly; AOF persistence (`appendfsync everysec`), named volume, `maxmemory-policy noeviction`, optional `REDIS_PASSWORD`
- **Multi-stage non-root image**: `node:22-alpine`, production-only `node_modules`, runs as `node`
- **Container hardening**: `init: true`, `read_only: true`, `/tmp` tmpfs, `cap_drop: [ALL]`, `no-new-privileges:true`, resource limits, JSON log rotation, `stop_grace_period: 15s`
- **Real healthchecks**:
  - `redis`: password-aware `redis-cli ping`
  - `api`: HTTP `GET /health` checking live Redis connectivity (`200` / `503`)
  - `workers`: heartbeat freshness check + live Redis ping (`dist/worker-healthcheck.js`)
- **BullMQ workflow guarantees**: parallel child execution, parent `getChildrenValues()` aggregation, exponential backoff retries, `failParentOnFailure: true`, and bounded job retention (`removeOnComplete` / `removeOnFail`)

## Project Structure

```text
├── Dockerfile                 # Multi-stage non-root Node 22 Alpine build
├── docker-compose.yml         # Redis 7, Express API, and BullMQ workers
├── .dockerignore              # Keeps Docker build context minimal
├── .env.example               # Environment variable template
├── tsconfig.json              # Strict TypeScript config
└── src/
    ├── connection.ts          # Env validation, shared Redis config, pingRedis()
    ├── types.ts               # Shared input/result TypeScript types
    ├── queues.ts              # Queues and FlowProducer helper
    ├── workers.ts             # BullMQ workers, concurrency, heartbeat, shutdown
    ├── worker-healthcheck.ts  # Worker container healthcheck script
    ├── server.ts              # Express API + Redis healthcheck + shutdown
    └── run-flow.ts            # Local one-shot demo script
```

## Quick Start (Docker — No Host Node/Redis Needed)

```bash
docker compose up --build -d
```

Check container status and health:

```bash
docker compose ps
```

View logs:

```bash
docker compose logs -f
docker compose logs -f api
docker compose logs -f workers
```

Stop containers (keeps Redis data volume):

```bash
docker compose down
```

Stop containers and delete persisted Redis data:

```bash
docker compose down -v
```

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Verifies API and live Redis connectivity (`200` or `503`) |
| `POST` | `/orders` | Validates payload and enqueues workflow (`202` or `400`) |
| `GET` | `/orders/:jobId` | Returns job state, input data, return value, failed reason, and child values |

### Trigger a workflow

**Bash / curl:**

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"customerEmail":"ada@example.com","item":"Keyboard","quantity":2,"amount":298}'
```

**PowerShell:**

```powershell
$res = Invoke-RestMethod -Method Post -Uri http://localhost:3000/orders `
  -ContentType "application/json" `
  -Body '{"customerEmail":"ada@example.com","item":"Keyboard","quantity":2,"amount":298}'
$res
Invoke-RestMethod -Uri "http://localhost:3000/orders/$($res.parentJobId)"
```

## Environment Variables

Copy `.env.example` to `.env` to override defaults (never commit `.env`):

| Variable | Default (Docker) | Default (Local) | Description |
| :--- | :--- | :--- | :--- |
| `REDIS_HOST` | `redis` | `127.0.0.1` | Redis hostname |
| `REDIS_PORT` | `6379` | `6379` | Redis port (`1-65535`) |
| `REDIS_PASSWORD` | _(empty)_ | _(empty)_ | Optional Redis auth password |
| `REDIS_MAXMEMORY` | `256mb` | — | Redis memory limit (`noeviction` policy) |
| `PORT` | `3000` | `3000` | Express API port (`1-65535`) |
| `STEPS_WORKER_CONCURRENCY` | `5` | `5` | Parallelism for `order-steps` worker |
| `WORKFLOW_WORKER_CONCURRENCY` | `1` | `1` | Parallelism for `order-workflow` worker |

## Local Development (Without Docker for App)

If you have Node.js 20+ and Redis running on `127.0.0.1:6379`:

```bash
npm install
npm run run:flow      # One-shot demo
npm run dev:workers   # Terminal 1
npm run dev:server    # Terminal 2
```

## Docker Branch Integration Order

These branches are stacked sequentially and should be reviewed/merged in order:

1. `feature/docker-redis`
2. `feature/docker-api`
3. `feature/docker-workers`
4. `feature/docker-healthchecks`
5. `feature/docker-production-hardening`

## License

[ISC](LICENSE)
