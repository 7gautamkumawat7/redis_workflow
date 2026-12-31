import { FlowProducer, Queue } from "bullmq";
import { redisConnection } from "./connection.js";
import type { FinalizeOrderResult, OrderInput } from "./types.js";

export const ORDER_STEPS_QUEUE = "order-steps";
export const ORDER_WORKFLOW_QUEUE = "order-workflow";

export const orderWorkflowQueue = new Queue<OrderInput, FinalizeOrderResult>(
  ORDER_WORKFLOW_QUEUE,
  { connection: redisConnection }
);

export const flowProducer = new FlowProducer({
  connection: redisConnection,
});

const DEFAULT_JOB_RETENTION = {
  removeOnComplete: { count: 100 },
  removeOnFail: { count: 100 },
};

/**
 * Enqueues a BullMQ parent-child flow for an order:
 * 1. `validate-payment` and `reserve-inventory` run in parallel on `order-steps`.
 * 2. `finalize-order` on `order-workflow` runs only after both children succeed.
 */
export async function enqueueOrderWorkflow(order: OrderInput) {
  return flowProducer.add({
    name: "finalize-order",
    queueName: ORDER_WORKFLOW_QUEUE,
    data: order,
    opts: {
      attempts: 3,
      backoff: { type: "exponential", delay: 1000 },
      ...DEFAULT_JOB_RETENTION,
    },
    children: [
      {
        name: "validate-payment",
        queueName: ORDER_STEPS_QUEUE,
        data: order,
        opts: {
          attempts: 3,
          backoff: { type: "exponential", delay: 500 },
          failParentOnFailure: true,
          ...DEFAULT_JOB_RETENTION,
        },
      },
      {
        name: "reserve-inventory",
        queueName: ORDER_STEPS_QUEUE,
        data: order,
        opts: {
          attempts: 3,
          backoff: { type: "exponential", delay: 500 },
          failParentOnFailure: true,
          ...DEFAULT_JOB_RETENTION,
        },
      },
    ],
  });
}
