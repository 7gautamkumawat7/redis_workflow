import { readFileSync } from "node:fs";
import { pingRedis } from "./connection.js";

const DEFAULT_HEARTBEAT_FILE = "/tmp/worker-heartbeat";
const MAX_HEARTBEAT_AGE_MS = 30_000;

async function main() {
  const heartbeatFile = process.env.WORKER_HEARTBEAT_FILE?.trim() || DEFAULT_HEARTBEAT_FILE;

  const rawTimestamp = readFileSync(heartbeatFile, "utf8").trim();
  const lastBeat = Number(rawTimestamp);
  if (!Number.isFinite(lastBeat) || Date.now() - lastBeat > MAX_HEARTBEAT_AGE_MS) {
    console.error("Worker heartbeat is missing or stale.");
    process.exit(1);
  }

  const redisOk = await pingRedis();
  if (!redisOk) {
    console.error("Worker healthcheck failed: Redis ping unsuccessful.");
    process.exit(1);
  }
}

main().catch((err) => {
  console.error("Worker healthcheck error:", err instanceof Error ? err.message : err);
  process.exit(1);
});
