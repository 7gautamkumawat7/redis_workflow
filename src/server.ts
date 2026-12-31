import express, { type Request, type Response } from "express";
import { enqueueOrderWorkflow, flowProducer, orderWorkflowQueue } from "./queues.js";
import type { OrderInput } from "./types.js";

const app = express();
app.use(express.json());

app.get("/health", (_req: Request, res: Response) => {
  res.json({ ok: true });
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

const port = Number(process.env.PORT ?? 3000);
const server = app.listen(port, () => {
  console.log(`Express API listening on http://localhost:${port}`);
});

async function shutdown() {
  console.log("Shutting down server...");
  server.close();
  await Promise.all([flowProducer.close(), orderWorkflowQueue.close()]);
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
