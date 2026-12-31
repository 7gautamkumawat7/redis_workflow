import type { ConnectionOptions } from "bullmq";
import Redis from "ioredis";

export function parsePositiveIntEnv(
  name: string,
  rawValue: string | undefined,
  fallback: number,
  max?: number
): number {
  if (rawValue === undefined || rawValue.trim() === "") {
    return fallback;
  }

  const parsed = Number(rawValue);
  if (!Number.isInteger(parsed) || parsed <= 0 || (max !== undefined && parsed > max)) {
    const range = max !== undefined ? `between 1 and ${max}` : "a positive integer";
    throw new Error(`Invalid ${name}="${rawValue}": expected ${range}`);
  }

  return parsed;
}

const redisHost = process.env.REDIS_HOST?.trim() || "127.0.0.1";
const redisPort = parsePositiveIntEnv("REDIS_PORT", process.env.REDIS_PORT, 6379, 65535);
const redisPassword = process.env.REDIS_PASSWORD?.trim();

export const redisConnection: ConnectionOptions = {
  host: redisHost,
  port: redisPort,
  ...(redisPassword ? { password: redisPassword } : {}),
  maxRetriesPerRequest: null,
};

/**
 * Checks live Redis reachability with a bounded timeout.
 * Uses a short-lived client so healthchecks fail fast instead of hanging.
 */
export async function pingRedis(timeoutMs = 2000): Promise<boolean> {
  const client = new Redis({
    host: redisHost,
    port: redisPort,
    ...(redisPassword ? { password: redisPassword } : {}),
    connectTimeout: timeoutMs,
    maxRetriesPerRequest: 1,
    lazyConnect: true,
    enableOfflineQueue: false,
    retryStrategy: () => null,
  });

  client.on("error", () => {
    // Handled by the rejected connect/ping promise below.
  });

  try {
    await client.connect();
    const reply = await client.ping();
    return reply === "PONG";
  } catch {
    return false;
  } finally {
    client.disconnect();
  }
}
