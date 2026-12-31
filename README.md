# Redis BullMQ Workflow

A simple, production-clean **parent–child workflow** example built with **Redis**, **BullMQ**, **TypeScript**, and **Express**.

It models an order workflow where two independent child steps run in parallel and a parent job automatically runs once both succeed:

```mermaid
flowchart LR
    API["POST /orders or run-flow.ts"] --> FP["FlowProducer.add()"]
    FP --> P["finalize-order (order-workflow)<br/>waiting-children"]
    FP --> C1["validate-payment (order-steps)"]
    FP --> C2["reserve-inventory (order-steps)"]
    C1 --> W["stepsWorker (concurrency: 5)"]
    C2 --> W
    W -->|"both complete"| PW["workflowWorker"]
    PW --> DONE["Aggregate results & complete order"]
```

## Features

- **Parallel child jobs** (`validate-payment` and `reserve-inventory`) on the `order-steps` queue
- **Automatic parent dependency** (`finalize-order` on `order-workflow`) using `job.getChildrenValues()`
- **Retries & failure propagation** with exponential backoff and `failParentOnFailure: true`
- **Bounded Redis storage** via `removeOnComplete` / `removeOnFail` (`count: 100`)
- **Dockerized Redis** with AOF persistence, named volume, and healthcheck
- **Two run modes**: one-shot demo script or separate workers + Express REST API

## Project Structure

```text
├── docker-compose.yml   # Redis 7 (AOF persistence + healthcheck)
├── .env.example         # Environment variable template
├── tsconfig.json        # Strict TypeScript config
└── src/
    ├── connection.ts    # Shared Redis connection config
    ├── types.ts         # Shared input/result TypeScript types
    ├── queues.ts        # Queue definitions and FlowProducer helper
    ├── workers.ts       # BullMQ workers for steps and parent workflow
    ├── run-flow.ts      # One-shot end-to-end demo script
    └── server.ts        # Express API (GET /health, POST /orders, GET /orders/:jobId)
```

## Prerequisites

- **Node.js 20+**
- **Docker** (or a local/hosted Redis instance)

## Quick Start

### 1. Install dependencies

```bash
npm install
```

### 2. Start Redis

```bash
docker compose up -d
```

### 3. Run the one-shot demo

Starts the workers, enqueues a sample order, waits for completion, prints the result, and exits cleanly:

```bash
npm run run:flow
```

## Run Workers + Express API Separately

Start in two terminals:

```bash
# Terminal 1: workers
npm run dev:workers

# Terminal 2: API server
npm run dev:server
```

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
```

### Check status

Using the `parentJobId` returned by `POST /orders`:

```bash
curl http://localhost:3000/orders/<parentJobId>
```

### Health check

```bash
curl http://localhost:3000/health
```

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Basic server health check |
| `POST` | `/orders` | Validates payload and enqueues a workflow (`202 Accepted` or `400 Bad Request`) |
| `GET` | `/orders/:jobId` | Returns job state, input data, return value, failed reason, and child results |

## Production Build

```bash
npm run typecheck
npm run build

# Terminal 1
npm run start:workers

# Terminal 2
npm run start:server
```

## Environment Variables

Copy `.env.example` if you want to customize settings (pass via your shell or `node --env-file=.env`):

| Variable | Default | Description |
| :--- | :--- | :--- |
| `REDIS_HOST` | `127.0.0.1` | Redis server hostname |
| `REDIS_PORT` | `6379` | Redis server port |
| `REDIS_PASSWORD` | _(unset)_ | Optional Redis password |
| `PORT` | `3000` | Express API port |

## Stopping Redis

```bash
# Keep data volume
docker compose down

# Remove containers and persisted Redis data
docker compose down -v
```

## License

[ISC](LICENSE)
