# Distributed Task Scheduler (TypeScript + Local Polyglot Stack)

A fault-tolerant, high-precision distributed task scheduler built in **TypeScript**, modeled after the architecture from *"Distributed Task Scheduler: System Design Interview"* (inspired by systems like AWS Step Functions). Designed to run **100% locally and free** using Node.js and Docker Compose.

---

## 1. Requirements

### Functional Requirements
- **Task Submission:** Submit one-off delayed tasks (run at an exact timestamp) or recurring tasks (using `cron` expressions).
- **Task Execution:** Execute arbitrary payloads at the scheduled time — e.g., HTTP webhooks, scripts, or message pushes.
- **Task Management:** Query the current state of any task (`pending`, `queued`, `running`, `completed`, `failed`, `canceled`) and cancel upcoming pending tasks.
- **Execution History & Auditing:** Persist execution outputs, status transitions, and logs for inspection.

### Non-Functional Requirements (Target Design Goals)
- **Scalability:** Architected to support 10,000+ task submissions/sec and 50,000 tasks/sec peak execution bursts.
- **High Availability:** Decoupled stateless services with durable persistence and broker-backed queues.
- **Reliability (Zero Data Loss):** Once a task submission is acknowledged, it is durably stored in PostgreSQL and guaranteed to execute at least once.
- **Precision & Latency:** Tasks begin execution within **< 200 ms** of their scheduled timestamp.

---

## 2. Polyglot Storage Architecture

To balance strict transactional state management, sub-second time-based lookups, burst buffering, and write-heavy logging, the system uses four specialized data stores:

| Store | Local Tech (Free / Open-Source) | Role in System | Why This Store? |
| :--- | :--- | :--- | :--- |
| **Relational DB** | **PostgreSQL** (Docker) | Source of truth for `TaskDefinition` and `TaskExecution` state machines | ACID transactions, row-level / optimistic locking (`version` column), reliable queries |
| **In-Memory Timer** | **Redis `ZSET`** (Docker) | High-speed scheduling buffer keyed by Unix epoch execution timestamp | Internal hash map ($O(1)$ lookup by `taskId` for cancellations) + skip list ($O(\log N)$ range queries by timestamp) |
| **Message Broker** | **RabbitMQ** (or Kafka) (Docker) | Durable execution queue decoupling schedulers from workers | Absorbs backpressure/spikes; supports per-message `ACK`, visibility/redelivery, and tenant-based queue routing |
| **Wide-Column Store** | **Apache Cassandra** (or ScyllaDB) (Docker) | Execution logs and audit history | Horizontally scalable, high write-throughput storage for millions of recurring execution logs |

### Core Data Models (PostgreSQL)
- **`TaskDefinition`:** User intent, payload (e.g., webhook URL, method, headers, body), retry policy, scheduling rule (one-off timestamp or `cron` expression), and `tenant_id`.
- **`TaskExecution`:** A single run instance of a task definition, tracking the state machine (`pending` -> `queued` -> `running` -> `completed` / `failed` / `canceled`), `idempotency_key`, `version` (for optimistic concurrency control), `picked_up_at`, and `finished_at`.

---

## 3. REST API Design

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/v1/tasks` | Submit a new one-off or recurring (`cron`) task; returns `taskId`. |
| `GET` | `/v1/tasks/:taskId` | Fetch current task state and metadata. |
| `DELETE` | `/v1/tasks/:taskId` | Cancel an upcoming `pending` task (updates Postgres + removes from Redis `ZSET`). |
| `GET` | `/v1/tasks/:taskId/executions` | Return paginated execution history and logs from Cassandra. |

---

## 4. Core Services

1. **API Gateway:** Routes requests, authenticates clients, and enforces rate limits.
2. **Task Management Service:** Validates payloads and `cron` expressions, persists tasks to PostgreSQL (`pending`), and—if scheduled in the near future (e.g., within 15 minutes)—pushes a lightweight reference directly into the Redis `ZSET`.
3. **Relay Nodes (Look-Ahead Cron):** Background batch workers that wake up periodically (e.g., every 5 minutes), query PostgreSQL for tasks due in the next 10 minutes, and stage them in Redis `ZSET`.
4. **Scheduler Nodes:** Lightweight pollers that check Redis `ZSET` every **100 ms** for tasks with `score <= now`, atomically pop them via a **Redis Lua script**, and publish them to tenant-routed queues in the message broker.
5. **Worker Nodes:** Stateless compute consumers that pull tasks from tenant queues, claim them in PostgreSQL, execute the payload (e.g., HTTP webhook), `ACK` the broker, update PostgreSQL, and write logs asynchronously to Cassandra.

---

## 5. Deep Dives & Distributed Systems Guarantees

### 5.1 High-Precision Scheduling (< 200 ms)
- **Push-Pull Time Partitioning:** Polling PostgreSQL every 100 ms would overwhelm the DB. Instead, the **Relay** does predictable batch queries every few minutes, while **Scheduler** nodes poll **Redis `ZSET`** in memory every 100 ms.
- **Atomic Handoff (Redis Lua Script):** Because Redis executes Lua scripts atomically on its single-threaded event loop, a single `ZRANGEBYSCORE` + `ZREM` Lua script ensures two concurrent schedulers can never pop the same task.
- **Thundering Herd Mitigation (Jitter):** For tasks without strict millisecond requirements (e.g., thousands of cron jobs set to `00:00`), an optional random jitter (e.g., `0–300 s`) spreads out execution spikes.

### 5.2 Worker Fault Tolerance
- **Visibility Timeouts & Explicit `ACK`:** When a worker pulls a message, the broker hides it (`invisible_until` / unacked delivery tag) rather than deleting it.
- **Heartbeats:** Long-running tasks periodically ping/extend the lock so healthy tasks aren't re-queued prematurely.
- **Crash Recovery:** If a worker crashes mid-execution, it stops sending heartbeats and never sends an `ACK`. Once the visibility timeout expires, the broker automatically makes the task visible for another healthy worker.

### 5.3 Execution Guarantees (At-Least-Once + Idempotency)
Strict exactly-once delivery over an unreliable network is impossible, so the system guarantees **at-least-once execution** paired with **idempotency**:
- **Optimistic Concurrency Control (PostgreSQL):** Before executing, a worker runs:
  ```sql
  UPDATE task_executions
  SET status = 'running', version = version + 1, picked_up_at = NOW()
  WHERE id = $1 AND status = 'queued' AND version = $2;
  ```
  If a duplicate worker picks up the same task, `version` no longer matches, 0 rows are updated, and the duplicate is safely discarded.
- **Outbound `Idempotency-Key`:** For HTTP webhooks, workers inject an `Idempotency-Key` header (`taskId + executionTimestamp`) so downstream services can deduplicate retried requests.

### 5.4 Scaling the Storage Layer
- **PostgreSQL:** Horizontal sharding by `tenant_id` (keeping a tenant's tasks localized) + time-based table partitioning (weekly/monthly) so old partitions can be cleanly dropped without expensive `DELETE` queries, keeping active B-tree indexes small and fast.
- **Redis:** Time-bucketed `ZSET` keys (e.g., `tasks:minute:2026-12-25T21:30`) distributed across a Redis Cluster via hash slots so no single `ZSET` grows to millions of elements.
- **Message Broker (Noisy-Neighbor Isolation):** Tasks are routed to tenant-specific queues using `hash(tenant_id)`, allowing workers to round-robin fairly across tenants.

---

## 6. High-Level Design Diagrams

### System Architecture (Submission & Execution Paths)

```mermaid
flowchart LR
    Client["Client"] --> GW["API Gateway"]
    GW --> TMS["Task Management Service"]

    TMS -->|"1. Persist task (pending)"| PG[("PostgreSQL\n(Definitions & State)")]
    TMS -->|"2. If due soon (< 15m)"| Redis[("Redis ZSET\n(Score = Epoch Time)")]

    Relay["Relay Nodes\n(Every 5m look-ahead)"] -->|"Query due in 10m"| PG
    Relay -->|"Stage task IDs"| Redis

    Sched["Scheduler Nodes\n(Poll every 100ms)"] <-->|"Atomic Lua Pop"| Redis
    Sched -->|"Route by hash(tenant_id)"| MQ[["RabbitMQ / Kafka\n(Tenant Queues)"]]

    MQ -->|"Consume + ACK / Heartbeat"| Workers["Worker Nodes"]
    Workers <-->|"Optimistic Lock\n(version + 1)"| PG
    Workers -->|"HTTP Webhook +\nIdempotency-Key"| Target["Downstream Target"]
    Workers -->|"Async Execution Logs"| Cass[("Cassandra\n(Audit & History)")]
```

### Task Execution Lifecycle & Fault Tolerance

```mermaid
stateDiagram-v2
    [*] --> Pending: POST /v1/tasks
    Pending --> Canceled: DELETE /v1/tasks/:id
    Pending --> Queued: Scheduler Lua pop -> Broker
    Queued --> Running: Worker claims (version + 1)
    Running --> Queued: Worker crash / visibility timeout
    Running --> Completed: Webhook 2xx + Broker ACK
    Running --> Failed: Retries exhausted
    Completed --> [*]
    Failed --> [*]
    Canceled --> [*]
```

### Atomic Scheduling & Crash Recovery Sequence

```mermaid
sequenceDiagram
    participant S as Scheduler Node
    participant R as Redis ZSET (Lua)
    participant B as RabbitMQ (Broker)
    participant W1 as Worker 1 (Crashes)
    participant W2 as Worker 2 (Healthy)
    participant DB as PostgreSQL

    S->>R: EVAL popDueTasks(now)
    R-->>S: [task_123] (atomically removed)
    S->>B: Publish task_123 (tenant queue)

    B->>W1: Deliver task_123 (unacked)
    Note over W1: Worker 1 crashes before ACK / DB update

    B-->>W2: Visibility / heartbeat expires -> Redeliver task_123
    W2->>DB: UPDATE ... SET status='running', version=version+1 WHERE version=1
    DB-->>W2: 1 row updated (lock acquired)
    W2->>W2: Execute HTTP webhook (Idempotency-Key)
    W2->>B: ACK task_123 (deleted from queue)
    W2->>DB: UPDATE status='completed'
```
