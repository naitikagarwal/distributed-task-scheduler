import Fastify from "fastify";
import { randomUUID } from "node:crypto";
import { CronExpressionParser } from "cron-parser";
import { pgPool, redis, cassandraClient} from "../../../packages/shared/src/clients";

const app = Fastify({ logger: true });
const ZSET_KEY = "tasks:zset";
const LOOKAHEAD_MS = 15 * 60 * 1000; // 15 minutes

interface CreateTaskBody {
  tenantId: string;
  payload: Record<string, unknown>;
  scheduleType: "one_off" | "cron";
  runAt?: string;
  cronExpr?: string;
}

// 1. Create a task
app.post<{ Body: CreateTaskBody }>("/v1/tasks", async (req, reply) => {
  const { tenantId, payload, scheduleType, runAt, cronExpr } = req.body;

  if (!tenantId || !payload || !scheduleType) {
    return reply.code(400).send({ error: "tenantId, payload, and scheduleType are required" });
  }

  let scheduledAt: Date;
  if (scheduleType === "one_off") {
    if (!runAt) return reply.code(400).send({ error: "runAt is required for one_off tasks" });
    scheduledAt = new Date(runAt);
    if (Number.isNaN(scheduledAt.getTime())) {
      return reply.code(400).send({ error: "Invalid runAt date" });
    }
  } else if (scheduleType === "cron") {
    if (!cronExpr) return reply.code(400).send({ error: "cronExpr is required for cron tasks" });
    scheduledAt = CronExpressionParser.parse(cronExpr).next().toDate();
  } else {
    return reply.code(400).send({ error: "scheduleType must be 'one_off' or 'cron'" });
  }

  const taskId = randomUUID();
  const executionId = randomUUID();
  const idempotencyKey = `${taskId}:${scheduledAt.getTime()}`;

  const client = await pgPool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `INSERT INTO task_definitions (id, tenant_id, payload, schedule_type, cron_expr)
       VALUES ($1, $2, $3, $4, $5)`,
      [taskId, tenantId, JSON.stringify(payload), scheduleType, cronExpr ?? null]
    );
    await client.query(
      `INSERT INTO task_executions (id, task_id, tenant_id, status, scheduled_at, idempotency_key)
       VALUES ($1, $2, $3, 'pending', $4, $5)`,
      [executionId, taskId, tenantId, scheduledAt, idempotencyKey]
    );
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }

  // If due within the next 15 minutes, stage directly in Redis ZSET
  if (scheduledAt.getTime() <= Date.now() + LOOKAHEAD_MS) {
    await redis.zadd(ZSET_KEY, scheduledAt.getTime(), executionId);
  }

  return reply.code(201).send({
    taskId,
    executionId,
    status: "pending",
    scheduledAt: scheduledAt.toISOString(),
  });
});

// 2. Get task status
app.get<{ Params: { taskId: string } }>("/v1/tasks/:taskId", async (req, reply) => {
  const { taskId } = req.params;
  const res = await pgPool.query(
    `SELECT d.id AS task_id, d.tenant_id, d.schedule_type, d.cron_expr,
            e.id AS execution_id, e.status, e.scheduled_at, e.picked_up_at, e.finished_at
     FROM task_definitions d
     JOIN task_executions e ON e.task_id = d.id
     WHERE d.id = $1
     ORDER BY e.created_at DESC
     LIMIT 1`,
    [taskId]
  );

  if (res.rowCount === 0) return reply.code(404).send({ error: "Task not found" });
  return reply.send(res.rows[0]);
});

// 3. Cancel a pending task
app.delete<{ Params: { taskId: string } }>("/v1/tasks/:taskId", async (req, reply) => {
  const { taskId } = req.params;
  const res = await pgPool.query<{ id: string }>(
    `UPDATE task_executions
     SET status = 'canceled'
     WHERE task_id = $1 AND status = 'pending'
     RETURNING id`,
    [taskId]
  );

  if (res.rowCount === 0) {
    return reply.code(404).send({ error: "No pending execution found for this task" });
  }

  const executionIds = res.rows.map((r) => r.id);
  await redis.zrem(ZSET_KEY, ...executionIds);

  return reply.send({ taskId, canceledExecutions: executionIds });
});

// 4. Get execution logs from Cassandra
app.get<{ Params: { taskId: string }; Querystring: { limit?: string } }>(
  "/v1/tasks/:taskId/executions",
  async (req, reply) => {
    const { taskId } = req.params;
    const limit = Math.min(Number(req.query.limit) || 20, 100);

    const result = await cassandraClient.execute(
      `SELECT execution_id, executed_at, status, http_status, response_body, error_message
       FROM scheduler_logs.execution_logs
       WHERE task_id = ?
       LIMIT ?`,
      [taskId, limit],
      { prepare: true }
    );

    return reply.send({ taskId, logs: result.rows });
  }
);

async function start() {
  await cassandraClient.connect();
  await app.listen({ port: 3001, host: "0.0.0.0" });
}

start().catch((err) => {
  app.log.error(err);
  process.exit(1);
});