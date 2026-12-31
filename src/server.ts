import express, { type NextFunction, type Request, type Response } from "express";
import { parsePositiveIntEnv, pingRedis } from "./connection.js";
import { enqueueOrderWorkflow, flowProducer, orderWorkflowQueue } from "./queues.js";
import type { OrderInput } from "./types.js";

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "100kb" }));

app.use((err: unknown, _req: Request, res: Response, next: NextFunction) => {
  if (err instanceof SyntaxError && "body" in err) {
    res.status(400).json({ error: "Invalid JSON payload" });
    return;
  }
  next(err);
});

orderWorkflowQueue.on("error", (err) => {
  console.error("[queue:order-workflow] error:", err.message);
});

flowProducer.on("error", (err) => {
  console.error("[flow-producer] error:", err.message);
});

app.get("/health", async (_req: Request, res: Response) => {
  const redisReady = await pingRedis();
  if (!redisReady) {
    res.status(503).json({ ok: false, redis: "disconnected" });
    return;
  }

  res.json({ ok: true, redis: "connected" });
});

function parseOrderInput(body: unknown): { order?: OrderInput; error?: string } {
  const input = (typeof body === "object" && body !== null ? body : {}) as Record<string, unknown>;

  const orderId = input.orderId ?? `ord_${Date.now()}`;
  const customerEmail = input.customerEmail ?? "customer@example.com";
  const item = input.item ?? "Mechanical Keyboard";
  const quantity = input.quantity ?? 1;
  const amount = input.amount ?? 149;

  if (typeof orderId !== "string" || orderId.trim() === "") {
    return { error: "orderId must be a non-empty string" };
  }
  if (typeof customerEmail !== "string" || !customerEmail.includes("@")) {
    return { error: "customerEmail must be a valid email string" };
  }
  if (typeof item !== "string" || item.trim() === "") {
    return { error: "item must be a non-empty string" };
  }
  if (typeof quantity !== "number" || !Number.isInteger(quantity) || quantity <= 0) {
    return { error: "quantity must be a positive integer" };
  }
  if (typeof amount !== "number" || !Number.isFinite(amount) || amount <= 0) {
    return { error: "amount must be a positive number" };
  }

  return {
    order: {
      orderId: orderId.trim(),
      customerEmail: customerEmail.trim(),
      item: item.trim(),
      quantity,
      amount,
    },
  };
}

app.post("/orders", async (req: Request, res: Response) => {
  try {
    const { order, error } = parseOrderInput(req.body);
    if (error || !order) {
      res.status(400).json({ error: error ?? "Invalid order payload" });
      return;
    }

    const flow = await enqueueOrderWorkflow(order);
    const childJobIds = (flow.children ?? []).map((child) => ({
      name: child.job.name,
      id: child.job.id,
    }));

    res.status(202).json({
      message: "Order workflow enqueued",
      parentJobId: flow.job.id,
      childJobs: childJobIds,
      order,
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : "Failed to enqueue workflow";
    res.status(500).json({ error: message });
  }
});

app.get("/orders/:jobId", async (req: Request, res: Response) => {
  try {
    const jobId = String(req.params.jobId);
    const job = await orderWorkflowQueue.getJob(jobId);

    if (!job) {
      res.status(404).json({ error: `Workflow job "${jobId}" not found` });
      return;
    }

    const [state, childrenValues] = await Promise.all([
      job.getState(),
      job.getChildrenValues(),
    ]);

    res.json({
      id: job.id,
      name: job.name,
      state,
      data: job.data,
      returnvalue: job.returnvalue ?? null,
      failedReason: job.failedReason ?? null,
      childrenValues,
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : "Failed to fetch job";
    res.status(500).json({ error: message });
  }
});

const port = parsePositiveIntEnv("PORT", process.env.PORT, 3000, 65535);
const server = app.listen(port, "0.0.0.0", () => {
  console.log(`Express API listening on http://0.0.0.0:${port}`);
});

let shuttingDown = false;

async function shutdown(signal: string) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  console.log(`Received ${signal}. Shutting down API server...`);

  const forceExitTimer = setTimeout(() => {
    console.error("Forced API shutdown after timeout.");
    process.exit(1);
  }, 10000);
  forceExitTimer.unref();

  try {
    await new Promise<void>((resolve, reject) => {
      server.close((err) => {
        if (err) {
          reject(err);
          return;
        }
        resolve();
      });
    });
    await Promise.all([flowProducer.close(), orderWorkflowQueue.close()]);
    console.log("API server shut down gracefully.");
    process.exit(0);
  } catch (err) {
    console.error("Error during API shutdown:", err);
    process.exit(1);
  }
}

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
