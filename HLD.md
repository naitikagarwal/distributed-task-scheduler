# High-Level Design (HLD) — Distributed Task Scheduler

This document explains the high-level architecture, data flow, distributed systems trade-offs, and failure-handling mechanisms behind the Distributed Task Scheduler.

---

## 1. End-to-End Architecture

The system splits cleanly into two paths:
1. **Submission Path (Write):** Accepts, validates, and durably persists tasks before acknowledging the client.
2. **Execution Path (Time-Triggered):** Stages near-term tasks in memory, fires them within < 200 ms of their scheduled time, and executes them reliably across workers.

```mermaid
flowchart LR
    Client["Client"] -->|"HTTP + x-api-key"| GW["API Gateway"]
    GW -->|"Rate Limit (Redis)"| TMS["Task Management Service"]

    TMS -->|"1. BEGIN/COMMIT\n(pending)"| PG[("PostgreSQL\n(Source of Truth)")]
    TMS -->|"2. If due <= 15m"| Redis[("Redis ZSET\n(tasks:zset)")]

    Relay["Relay Node\n(Look-ahead Batch)"] -->|"Poll pending\ndue in <= 15m"| PG
    Relay -->|"ZADD (idempotent)"| Redis

    Sched["Scheduler Node\n(100ms Loop)"] <-->|"Atomic Lua\nZRANGEBYSCORE + ZREM"| Redis
    Sched -->|"Update status='queued'"| PG
    Sched -->|"Route by hash(tenant_id)"| MQ[["RabbitMQ\n(tasks.shard.0..3)"]]

    MQ -->|"Prefetch(1) + Manual ACK"| Workers["Worker Node"]
    Workers <-->|"Optimistic Lock\n(version + 1)"| PG
    Workers -->|"HTTP Webhook +\nIdempotency-Key"| Target["Downstream Webhook"]
    Workers -->|"Insert Log"| Cass[("Cassandra\n(execution_logs)")]
```

---

## 2. Polyglot Storage Rationale

No single database handles transactional state machines, sub-second time-sorted polling, burst buffering, and massive append-only logs equally well:

| Layer | Store | Data Structure / Mechanism | Why? |
| :--- | :--- | :--- | :--- |
| **Source of Truth** | **PostgreSQL** | `task_definitions` + `task_executions` (`version`, `status`, `(status, scheduled_at)` index) | ACID transactions and optimistic concurrency control prevent race conditions when claiming tasks. |
| **Timer Buffer** | **Redis `ZSET`** | Hash map ($O(1)$ by `executionId`) + Skip list ($O(\log N)$ by Unix epoch score) | Avoids hammering PostgreSQL with `SELECT` queries every 100 ms; supports instant cancellation via `ZREM`. |
| **Execution Queue** | **RabbitMQ** | Durable shard queues (`tasks.shard.0..3`) with manual `ACK` | Decouples scheduling from execution, absorbs spikes, and prevents noisy-neighbor starvation via tenant hashing. |
| **Audit Logs** | **Cassandra** | Partitioned by `task_id`, clustered by `executed_at DESC` | High write throughput for millions of recurring execution logs without bloating PostgreSQL. |

---

## 3. High-Precision Scheduling (< 200 ms)

Polling PostgreSQL every 100 ms across millions of rows would saturate disk I/O and lock tables. Instead, the system uses a **push-pull time-partitioned pipeline**:

1. **Look-Ahead Relay:** Periodically queries PostgreSQL for `pending` executions due within the next 15 minutes and stages their IDs into Redis `ZSET` (`score = scheduled_at` in epoch ms).
2. **Fast Path on Submission:** If a newly submitted task is already due within 15 minutes, `task-service` stages it into Redis `ZSET` immediately so it doesn't wait for the next Relay cycle.
3. **Atomic Lua Pop:** Scheduler nodes poll Redis every 100 ms using a Lua script that executes `ZRANGEBYSCORE` and `ZREM` atomically on Redis's single-threaded event loop—ensuring concurrent scheduler instances never pop the same execution.
4. **Thundering Herd Mitigation (Design Pattern):** For non-strict cron jobs (e.g., thousands scheduled at `00:00`), optional random jitter (`0–300 s`) can be added to spread execution spikes.

---

## 4. Task Lifecycle & State Machine

```mermaid
stateDiagram-v2
    [*] --> pending: POST /v1/tasks
    pending --> canceled: DELETE /v1/tasks/:taskId
    pending --> queued: Scheduler Lua pop -> RabbitMQ
    queued --> running: Worker claims (version + 1)
    running --> queued: Worker crash / NACK redelivery
    running --> completed: Webhook 2xx + Broker ACK
    running --> failed: Webhook error / non-2xx
    completed --> [*]
    failed --> [*]
    canceled --> [*]
```

---

## 5. Worker Fault Tolerance & Execution Guarantees

Strict **exactly-once** delivery over an unreliable network is impossible. Instead, the system guarantees **at-least-once delivery** paired with **idempotency**:

1. **Manual `ACK` & Crash Redelivery:** Workers consume with `prefetch(1)` and `noAck: false`. If a worker crashes before calling `channel.ack(msg)`, RabbitMQ automatically redelivers the message to another healthy worker.
2. **Optimistic Concurrency Control (PostgreSQL):** Before executing a webhook, the worker atomically claims the row:
   ```sql
   UPDATE task_executions
   SET status = 'running', version = version + 1, picked_up_at = NOW()
   WHERE id = $1 AND status = 'queued' AND version = $2;
   ```
   If another worker already claimed it, `rowCount === 0` and the duplicate is safely discarded.
3. **Outbound `Idempotency-Key`:** Every HTTP webhook call includes `Idempotency-Key: <taskId>:<scheduledAtMs>` so downstream services can deduplicate retried calls.

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant R as Redis ZSET (Lua)
    participant B as RabbitMQ
    participant W1 as Worker 1 (Crashes)
    participant W2 as Worker 2 (Healthy)
    participant DB as PostgreSQL
    participant C as Cassandra

    S->>R: EVAL popDueTasks(now)
    R-->>S: [exec_123] (atomically removed)
    S->>DB: UPDATE status='queued' WHERE status='pending'
    S->>B: Publish exec_123 -> tasks.shard.k

    B->>W1: Deliver exec_123 (unacked)
    Note over W1: Worker 1 crashes before ACK / claim

    B-->>W2: Redeliver exec_123
    W2->>DB: UPDATE status='running', version=version+1 WHERE version=1
    DB-->>W2: 1 row updated (lock acquired)
    W2->>W2: POST webhook (Idempotency-Key)
    W2->>DB: UPDATE status='completed'
    W2->>C: INSERT INTO execution_logs
    W2->>B: ACK exec_123
```

---

## 6. Scaling Strategies (Production Path)

- **PostgreSQL:**
  - **Horizontal Sharding:** Shard by `tenant_id` so all tasks for a customer live on the same database node.
  - **Time-Based Table Partitioning:** Partition `task_executions` by week/month so old partitions can be dropped cleanly without expensive `DELETE` queries.
- **Redis:**
  - **Time-Bucketed Keys:** Partition `tasks:zset` into minute buckets (e.g., `tasks:zset:2026-12-25T21:30`) across a Redis Cluster so no single sorted set grows to millions of entries.
- **Broker Queues:**
  - **Tenant-Sharded Routing:** `hash(tenant_id) % N` isolates heavy tenants from starving other tenants' tasks.
