import { pgPool, redis, connectRabbitMQ } from "../../../packages/shared/src/clients";

const ZSET_KEY = "tasks:zset";
const POLL_MS = 100;
const BATCH_SIZE = 50;
const NUM_SHARDS = 4;

// Atomic Lua script: fetch due tasks and remove them in one indivisible step
const POP_DUE_TASKS_LUA = `
  local tasks = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
  if #tasks > 0 then
    redis.call('ZREM', KEYS[1], unpack(tasks))
  end
  return tasks
`;

function getTenantQueue(tenantId: string): string {
  let hash = 0;
  for (let i = 0; i < tenantId.length; i++) {
    hash = (hash * 31 + tenantId.charCodeAt(i)) >>> 0;
  }
  return `tasks.shard.${hash % NUM_SHARDS}`;
}

async function start() {
  const { channel } = await connectRabbitMQ();

  // Ensure all shard queues exist and are durable
  for (let i = 0; i < NUM_SHARDS; i++) {
    await channel.assertQueue(`tasks.shard.${i}`, { durable: true });
  }

  console.log("[Scheduler] Started (polling every 100ms).");

  let isPolling = false;
  setInterval(async () => {
    if (isPolling) return;
    isPolling = true;

    try {
      const now = Date.now();
      const executionIds = (await redis.eval(
        POP_DUE_TASKS_LUA,
        1,
        ZSET_KEY,
        now,
        BATCH_SIZE
      )) as string[];

      for (const executionId of executionIds) {
        // Mark as 'queued' only if still 'pending' (ignores canceled tasks)
        const res = await pgPool.query<{ id: string; tenant_id: string; version: number }>(
          `UPDATE task_executions
           SET status = 'queued'
           WHERE id = $1 AND status = 'pending'
           RETURNING id, tenant_id, version`,
          [executionId]
        );

        const row = res.rows[0];
        if (res.rowCount === 0 || !row) continue;

        const { tenant_id, version } = row;
        const queue = getTenantQueue(tenant_id);
        const message = JSON.stringify({ executionId, tenantId: tenant_id, version });

        channel.sendToQueue(queue, Buffer.from(message), { persistent: true });
        console.log(`[Scheduler] Queued execution ${executionId} -> ${queue}`);
      }
    } catch (err) {
      console.error("[Scheduler] Error:", err);
    } finally {
      isPolling = false;
    }
  }, POLL_MS);
}

start().catch((err) => {
  console.error("[Scheduler] Fatal:", err);
  process.exit(1);
});