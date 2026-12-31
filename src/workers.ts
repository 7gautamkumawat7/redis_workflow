import { rmSync, writeFileSync } from "node:fs";
import { Worker, type Job } from "bullmq";
import { parsePositiveIntEnv, redisConnection } from "./connection.js";
import { ORDER_STEPS_QUEUE, ORDER_WORKFLOW_QUEUE } from "./queues.js";
import type {
  FinalizeOrderResult,
  InventoryResult,
  OrderInput,
  PaymentResult,
} from "./types.js";

const DEFAULT_HEARTBEAT_FILE = "/tmp/worker-heartbeat";

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isPaymentResult(value: unknown): value is PaymentResult {
  return typeof value === "object" && value !== null && "transactionId" in value;
}

function isInventoryResult(value: unknown): value is InventoryResult {
  return typeof value === "object" && value !== null && "reserved" in value;
}

async function processOrderStep(
  job: Job<OrderInput, PaymentResult | InventoryResult>
): Promise<PaymentResult | InventoryResult> {
  const { orderId, item, quantity, amount } = job.data;

  switch (job.name) {
    case "validate-payment": {
      console.log(`[step:validate-payment] Charging $${amount} for order ${orderId}...`);
      await job.updateProgress(50);
      await sleep(500);
      await job.updateProgress(100);
      return {
        paid: true,
        transactionId: `tx_${orderId}`,
        amount,
      };
    }

    case "reserve-inventory": {
      console.log(`[step:reserve-inventory] Reserving ${quantity}x "${item}" for order ${orderId}...`);
      await job.updateProgress(50);
      await sleep(700);
      await job.updateProgress(100);
      return {
        reserved: true,
        item,
        quantity,
      };
    }

    default:
      throw new Error(`Unknown step job: ${job.name}`);
  }
}

async function processWorkflowParent(
  job: Job<OrderInput, FinalizeOrderResult>
): Promise<FinalizeOrderResult> {
  const { orderId, customerEmail } = job.data;
  console.log(`[workflow:finalize-order] All child steps finished for order ${orderId}.`);

  const childrenValues = await job.getChildrenValues<PaymentResult | InventoryResult>();
  const values = Object.values(childrenValues);
  const payment = values.find(isPaymentResult);
  const inventory = values.find(isInventoryResult);

  await sleep(300);
  console.log(`[workflow:finalize-order] Sent confirmation email to ${customerEmail}.`);

  const result: FinalizeOrderResult = {
    orderId,
    status: "completed",
    completedAt: new Date().toISOString(),
  };

  if (payment) {
    result.payment = payment;
  }
  if (inventory) {
    result.inventory = inventory;
  }

  return result;
}

export function startWorkers() {
  const stepsConcurrency = parsePositiveIntEnv(
    "STEPS_WORKER_CONCURRENCY",
    process.env.STEPS_WORKER_CONCURRENCY,
    5
  );
  const workflowConcurrency = parsePositiveIntEnv(
    "WORKFLOW_WORKER_CONCURRENCY",
    process.env.WORKFLOW_WORKER_CONCURRENCY,
    1
  );

  const stepsWorker = new Worker<OrderInput, PaymentResult | InventoryResult>(
    ORDER_STEPS_QUEUE,
    processOrderStep,
    { connection: redisConnection, concurrency: stepsConcurrency }
  );

  const workflowWorker = new Worker<OrderInput, FinalizeOrderResult>(
    ORDER_WORKFLOW_QUEUE,
    processWorkflowParent,
    { connection: redisConnection, concurrency: workflowConcurrency }
  );

  stepsWorker.on("ready", () => {
    console.log(`[worker:order-steps] ready (concurrency=${stepsConcurrency})`);
  });

  workflowWorker.on("ready", () => {
    console.log(`[worker:order-workflow] ready (concurrency=${workflowConcurrency})`);
  });

  stepsWorker.on("completed", (job, result) => {
    console.log(`[completed] ${job.name} (${job.id}) ->`, result);
  });

  stepsWorker.on("failed", (job, err) => {
    console.error(`[failed] ${job?.name ?? "unknown"} (${job?.id ?? "?"}):`, err.message);
  });

  workflowWorker.on("completed", (job, result) => {
    console.log(`[completed] ${job.name} (${job.id}) ->`, result);
  });

  workflowWorker.on("failed", (job, err) => {
    console.error(`[failed] ${job?.name ?? "unknown"} (${job?.id ?? "?"}):`, err.message);
  });

  stepsWorker.on("error", (err) => {
    console.error("[worker:order-steps] error:", err.message);
  });

  workflowWorker.on("error", (err) => {
    console.error("[worker:order-workflow] error:", err.message);
  });

  const close = async () => {
    console.log("Shutting down BullMQ workers...");
    await Promise.all([stepsWorker.close(), workflowWorker.close()]);
  };

  return { stepsWorker, workflowWorker, close };
}

function writeHeartbeat(heartbeatFile: string) {
  try {
    writeFileSync(heartbeatFile, String(Date.now()), "utf8");
  } catch (err) {
    console.error("[worker:heartbeat] failed to write heartbeat:", err);
  }
}

function removeHeartbeat(heartbeatFile: string) {
  try {
    rmSync(heartbeatFile, { force: true });
  } catch {
    // Ignore cleanup errors during shutdown.
  }
}

if (require.main === module) {
  const heartbeatFile = process.env.WORKER_HEARTBEAT_FILE?.trim() || DEFAULT_HEARTBEAT_FILE;
  const { stepsWorker, workflowWorker, close } = startWorkers();
  let heartbeatTimer: NodeJS.Timeout | undefined;
  let shuttingDown = false;

  console.log("BullMQ workers starting...");

  Promise.all([stepsWorker.waitUntilReady(), workflowWorker.waitUntilReady()])
    .then(() => {
      if (shuttingDown) {
        return;
      }
      writeHeartbeat(heartbeatFile);
      heartbeatTimer = setInterval(() => writeHeartbeat(heartbeatFile), 10000);
      heartbeatTimer.unref();
      console.log("BullMQ workers listening for jobs...");
    })
    .catch((err) => {
      console.error("Failed to initialize BullMQ workers:", err);
      process.exit(1);
    });

  const shutdown = async (signal: string) => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    console.log(`Received ${signal}. Shutting down BullMQ workers...`);

    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
    }
    removeHeartbeat(heartbeatFile);

    const forceExitTimer = setTimeout(() => {
      console.error("Forced worker shutdown after timeout.");
      process.exit(1);
    }, 10000);
    forceExitTimer.unref();

    try {
      await close();
      console.log("BullMQ workers shut down gracefully.");
      process.exit(0);
    } catch (err) {
      console.error("Error during worker shutdown:", err);
      process.exit(1);
    }
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}
