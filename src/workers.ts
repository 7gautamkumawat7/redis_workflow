import { Worker, type Job } from "bullmq";
import { redisConnection } from "./connection.js";
import { ORDER_STEPS_QUEUE, ORDER_WORKFLOW_QUEUE } from "./queues.js";
import type {
  FinalizeOrderResult,
  InventoryResult,
  OrderInput,
  PaymentResult,
} from "./types.js";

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
  const stepsWorker = new Worker<OrderInput, PaymentResult | InventoryResult>(
    ORDER_STEPS_QUEUE,
    processOrderStep,
    { connection: redisConnection, concurrency: 5 }
  );

  const workflowWorker = new Worker<OrderInput, FinalizeOrderResult>(
    ORDER_WORKFLOW_QUEUE,
    processWorkflowParent,
    { connection: redisConnection }
  );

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

if (require.main === module) {
  const { close } = startWorkers();
  console.log("BullMQ workers listening for jobs...");

  const shutdown = async () => {
    await close();
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}
