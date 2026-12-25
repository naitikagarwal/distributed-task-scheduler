import { pgPool, redis } from "../../../packages/shared/src/clients";

const ZSET_KEY = "tasks:zset";
const POLL_INTERVAL_MS = 10_000; // 10 seconds for local dev (e.g. 5 min in prod)

async function stageUpcomingTasks() {
  const res = await pgPool.query<{ id: string; scheduled_at: Date }>(
    `SELECT id, scheduled_at
     FROM task_executions
     WHERE status = 'pending'
       AND scheduled_at <= NOW() + INTERVAL '15 minutes'
     ORDER BY scheduled_at ASC
     LIMIT 1000`
  );

  if (res.rows.length === 0) {
    console.log("[Relay] No upcoming tasks to stage.");
    return;
  }

  const pipeline = redis.pipeline();
  for (const row of res.rows) {
    pipeline.zadd(ZSET_KEY, new Date(row.scheduled_at).getTime(), row.id);
  }
  await pipeline.exec();

  console.log(`[Relay] Staged ${res.rows.length} task(s) into Redis ZSET.`);
}

async function start() {
  console.log("[Relay] Started.");
  await stageUpcomingTasks();
  setInterval(() => {
    stageUpcomingTasks().catch((err) => console.error("[Relay] Error:", err));
  }, POLL_INTERVAL_MS);
}

start();