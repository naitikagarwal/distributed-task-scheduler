import type { ConsumeMessage } from "amqplib";
import { randomUUID } from "node:crypto";
import { CronExpressionParser } from "cron-parser";
import { pgPool, redis, connectRabbitMQ, cassandraClient } from "../../../packages/shared/src/clients";
const NUM_SHARDS = 4;

interface QueueMessage {
    executionId: string;
    tenantId: string;
    version: number;
}

async function handleMessage(
    msg: ConsumeMessage,
    channel: Awaited<ReturnType<typeof connectRabbitMQ>>["channel"]
) {
    const { executionId, version } = JSON.parse(msg.content.toString()) as QueueMessage;

    // 1. Optimistic Lock: claim the task only if status='queued' and version matches
    const claimRes = await pgPool.query<{ task_id: string; idempotency_key: string }>(
        `UPDATE task_executions
     SET status = 'running', version = version + 1, picked_up_at = NOW()
     WHERE id = $1 AND status = 'queued' AND version = $2
     RETURNING task_id, idempotency_key`,
        [executionId, version]
    );

    const claimed = claimRes.rows[0];
    if (claimRes.rowCount === 0 || !claimed) {
        console.log(`[Worker] Duplicate or already claimed: ${executionId}`);
        channel.ack(msg);
        return;
    }

    const { task_id: taskId, idempotency_key: idempotencyKey } = claimed;

    // 2. Fetch task payload
    const defRes = await pgPool.query<{
        payload: { url: string; method?: string; body?: unknown };
        schedule_type: "one_off" | "cron";
        cron_expr: string | null;
        tenant_id: string;
    }>(
        `SELECT payload, schedule_type, cron_expr, tenant_id FROM task_definitions WHERE id = $1`,
        [taskId]
    );
    const def = defRes.rows[0];
    if (!def) {
        console.error(`[Worker] Missing task_definition for task ${taskId}`);
        channel.ack(msg);
        return;
    }
    const { payload, schedule_type, cron_expr, tenant_id } = def;
    const { url, method = "POST", body } = payload;

    // 3. Execute HTTP webhook with Idempotency-Key
    let status: "completed" | "failed" = "completed";
    let httpStatus: number | null = null;
    let responseBody = "";
    let errorMessage: string | null = null;

    try {
        const response = await fetch(url, {
            method,
            headers: {
                "Content-Type": "application/json",
                "Idempotency-Key": idempotencyKey,
            },
            body: body ? JSON.stringify(body) : null,
        });

        httpStatus = response.status;
        responseBody = (await response.text()).slice(0, 1000);
        if (!response.ok) status = "failed";
    } catch (err) {
        status = "failed";
        errorMessage = err instanceof Error ? err.message : String(err);
    }

    // 4. Update Postgres + Write log to Cassandra + ACK RabbitMQ
    await pgPool.query(
        `UPDATE task_executions SET status = $1, finished_at = NOW() WHERE id = $2`,
        [status, executionId]
    );

    await cassandraClient.execute(
        `INSERT INTO scheduler_logs.execution_logs
     (task_id, executed_at, execution_id, status, http_status, response_body, error_message)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
        [taskId, new Date(), executionId, status, httpStatus, responseBody, errorMessage],
        { prepare: true }
    );

    channel.ack(msg);
    if (schedule_type === "cron" && cron_expr) {
        const nextRun = CronExpressionParser.parse(cron_expr).next().toDate();
        const nextExecId = randomUUID();
        await pgPool.query(
            `INSERT INTO task_executions (id, task_id, tenant_id, status, scheduled_at, idempotency_key)
     VALUES ($1, $2, $3, 'pending', $4, $5)`,
            [nextExecId, taskId, tenant_id, nextRun, `${taskId}:${nextRun.getTime()}`]
        );
        if (nextRun.getTime() <= Date.now() + 15 * 60 * 1000) {
            await redis.zadd("tasks:zset", nextRun.getTime(), nextExecId);
        }
        console.log(`[Worker] Scheduled next cron run ${nextExecId} at ${nextRun.toISOString()}`);
    }
    console.log(`[Worker] Executed ${executionId} -> ${status} (HTTP ${httpStatus ?? "ERR"})`);
}

async function start() {
    await cassandraClient.connect();
    const { channel } = await connectRabbitMQ();
    await channel.prefetch(1);

    for (let i = 0; i < NUM_SHARDS; i++) {
        const queue = `tasks.shard.${i}`;
        await channel.assertQueue(queue, { durable: true });
        await channel.consume(
            queue,
            (msg) => {
                if (!msg) return;
                handleMessage(msg, channel).catch((err) => {
                    console.error("[Worker] Unexpected error:", err);
                    channel.nack(msg, false, true); // requeue on unexpected crash/error
                });
            },
            { noAck: false }
        );
    }

    console.log("[Worker] Listening on all shard queues...");
}

start().catch((err) => {
    console.error("[Worker] Fatal:", err);
    process.exit(1);
});