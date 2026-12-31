import type { ConnectionOptions } from "bullmq";

const password = process.env.REDIS_PASSWORD;

export const redisConnection: ConnectionOptions = {
  host: process.env.REDIS_HOST ?? "127.0.0.1",
  port: Number(process.env.REDIS_PORT ?? 6379),
  ...(password ? { password } : {}),
  maxRetriesPerRequest: null,
};
