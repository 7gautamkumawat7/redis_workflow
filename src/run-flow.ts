
import { QueueEvents } from "bullmq";
import { redisConnection } from "./connection.js";
import {
  ORDER_WORKFLOW_QUEUE,
  enqueueOrderWorkflow,
  flowProducer,
  orderWorkflowQueue,
} from "./queues.js";
import { startWorkers } from "./workers.js";

async function main() {
  const workers = startWorkers();
  const queueEvents = new QueueEvents(ORDER_WORKFLOW_QUEUE, {
    connection: redisConnection,
  });

  try {
    await queueEvents.waitUntilReady();

    const order = {
      orderId: `ord_${Date.now()}`,
      customerEmail: "ada@example.com",
      item: "Mechanical Keyboard",
      quantity: 2,
      amount: 298,
    };

    console.log("Enqueuing BullMQ order workflow:", order);
    const flow = await enqueueOrderWorkflow(order);
    console.log("Parent job ID:", flow.job.id);

    const result = await flow.job.waitUntilFinished(queueEvents, 15000);
    console.log("Workflow finished with result:", result);
  } finally {
    await queueEvents.close();
    await workers.close();
    await Promise.all([flowProducer.close(), orderWorkflowQueue.close()]);
  }
}

main().catch((err) => {
  console.error("Workflow run failed:", err);
  process.exit(1);
});
