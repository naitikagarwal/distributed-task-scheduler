# Distributed Task Scheduler

A fault-tolerant, high-precision distributed task scheduler built in **TypeScript** with a polyglot persistence architecture (PostgreSQL, Redis, RabbitMQ, and Cassandra). Designed to run locally using Node.js and Docker Compose.

> For a detailed architectural walkthrough and system diagrams, see **[HLD.md](./HLD.md)**.

---

## 1. Project Structure

```text
.
├── infra/
│   ├── docker-compose.yml   # PostgreSQL, Redis, RabbitMQ, Cassandra
│   ├── schema.sql           # PostgreSQL tables & indexes
│   └── cassandra.cql        # Cassandra keyspace & execution_logs table
├── packages/
│   └── shared/src/
│       ├── clients.ts       # Shared DB & broker clients
│       └── test-connections.ts
├── services/
│   ├── api-gateway/         # Port 3000: API key auth, Redis rate limiting, proxy
│   ├── task-service/        # Port 3001: REST API for task CRUD & log queries
│   ├── relay/               # Background look-ahead stager (Postgres -> Redis ZSET)
│   ├── scheduler/           # 100ms poller + atomic Redis Lua pop -> RabbitMQ
│   └── worker/              # Queue consumer, webhook runner, Cassandra logger, cron loop
├── .env.example
├── HLD.md                   # High-Level Design & Architecture Diagrams
├── package.json
└── tsconfig.json
```

---

## 2. Local Setup & Running

### Prerequisites
- **Node.js** `v20+` (tested on `v24`)
- **Docker** & **Docker Compose**

### Step 1: Install Dependencies
```bash
npm install
```

### Step 2: Configure Environment Variables
```bash
cp .env.example .env
```
Default `.env.example` values:
```env
DATABASE_URL=postgres://scheduler:scheduler_pass@localhost:5433/scheduler_db
REDIS_URL=redis://localhost:6379
RABBITMQ_URL=amqp://scheduler:scheduler_pass@localhost:5672
CASSANDRA_CONTACT_POINTS=127.0.0.1
CASSANDRA_DATACENTER=datacenter1
CASSANDRA_KEYSPACE=scheduler_logs
```

### Step 3: Start Infrastructure (Docker)
```bash
docker compose -f infra/docker-compose.yml up -d
```
Verify all 4 containers are running (`docker ps`):
- **PostgreSQL:** `localhost:5433`
- **Redis:** `localhost:6379`
- **RabbitMQ:** `localhost:5672` (Management UI: `http://localhost:15672`, user/pass: `scheduler` / `scheduler_pass`)
- **Cassandra:** `localhost:9042` *(allow ~30–60s after startup for CQL to become ready)*

### Step 4: Initialize Database Schemas
```bash
docker exec -i scheduler-postgres psql -U scheduler -d scheduler_db < infra/schema.sql
docker exec -i scheduler-cassandra cqlsh < infra/cassandra.cql
```

*(Optional)* Verify all 4 connections from TypeScript:
```bash
npx tsx packages/shared/src/test-connections.ts
```

### Step 5: Start the Services
Open 5 terminals in the project root and run:

```bash
# Terminal 1 - Task Management Service (port 3001)
npx tsx services/task-service/src/index.ts

# Terminal 2 - API Gateway (port 3000)
npx tsx services/api-gateway/src/index.ts

# Terminal 3 - Relay (look-ahead batch stager)
npx tsx services/relay/src/index.ts

# Terminal 4 - Scheduler (100ms Redis Lua poller)
npx tsx services/scheduler/src/index.ts

# Terminal 5 - Worker (executes webhooks & logs to Cassandra)
npx tsx services/worker/src/index.ts
```

### Step 6: Test the API
All requests through the API Gateway require `x-api-key: dev-secret-key` (configurable via `API_KEY` in `.env`).

**Schedule a one-off task (10 seconds from now):**
```bash
curl -X POST http://localhost:3000/v1/tasks \
  -H "Content-Type: application/json" \
  -H "x-api-key: dev-secret-key" \
  -d "{\"tenantId\":\"acme\",\"scheduleType\":\"one_off\",\"runAt\":\"$(date -u -d '+10 seconds' +%Y-%m-%dT%H:%M:%SZ)\",\"payload\":{\"url\":\"https://httpbin.org/post\",\"body\":{\"hello\":\"world\"}}}"
```

**Schedule a recurring cron task (every minute):**
```bash
curl -X POST http://localhost:3000/v1/tasks \
  -H "Content-Type: application/json" \
  -H "x-api-key: dev-secret-key" \
  -d '{"tenantId":"acme","scheduleType":"cron","cronExpr":"* * * * *","payload":{"url":"https://httpbin.org/post","body":{"cron":true}}}'
```

**Check task status:**
```bash
curl -H "x-api-key: dev-secret-key" http://localhost:3000/v1/tasks/<TASK_ID>
```

**View execution logs (from Cassandra):**
```bash
curl -H "x-api-key: dev-secret-key" http://localhost:3000/v1/tasks/<TASK_ID>/executions
```

**Cancel a pending task:**
```bash
curl -X DELETE -H "x-api-key: dev-secret-key" http://localhost:3000/v1/tasks/<TASK_ID>
```

---

## 3. Requirements

### Functional Requirements
- **Task Submission:** Submit one-off delayed tasks (at an exact timestamp) or recurring tasks (`cron` expressions).
- **Task Execution:** Execute payloads (e.g., HTTP webhooks) at the scheduled time.
- **Task Management:** Query task state (`pending`, `queued`, `running`, `completed`, `failed`, `canceled`) and cancel upcoming pending tasks.
- **Execution History & Auditing:** Persist execution outputs, HTTP status codes, and errors for auditing.

### Non-Functional Requirements (Target Design Goals)
- **Scalability:** Architected for 10,000+ task submissions/sec and 50,000 tasks/sec peak execution bursts.
- **High Availability:** Decoupled stateless services with durable persistence and broker-backed queues.
- **Reliability (Zero Data Loss):** Once acknowledged, tasks are durably stored in PostgreSQL and guaranteed to execute at least once.
- **Precision & Latency:** Tasks begin execution within **< 200 ms** of their scheduled timestamp.

---

## 4. Polyglot Storage Architecture

| Store | Technology | Role in System | Why This Store? |
| :--- | :--- | :--- | :--- |
| **Relational DB** | **PostgreSQL** | Source of truth for `TaskDefinition` and `TaskExecution` state machines | ACID transactions, optimistic locking (`version` column), reliable queries |
| **In-Memory Timer** | **Redis `ZSET`** | High-speed scheduling buffer keyed by Unix epoch execution timestamp | Internal hash map ($O(1)$ lookup by ID for cancellations) + skip list ($O(\log N)$ range queries by timestamp) |
| **Message Broker** | **RabbitMQ** | Durable execution queue decoupling schedulers from workers | Absorbs backpressure/spikes; supports per-message `ACK`, redelivery on crash, and tenant-sharded queues |
| **Wide-Column Store** | **Apache Cassandra** | Execution logs and audit history | Horizontally scalable, high write-throughput storage for millions of execution logs |

---

## 5. REST API Reference

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/v1/tasks` | Submit a new one-off or recurring (`cron`) task; returns `taskId`. |
| `GET` | `/v1/tasks/:taskId` | Fetch current task state and metadata. |
| `DELETE` | `/v1/tasks/:taskId` | Cancel an upcoming `pending` task (updates Postgres + removes from Redis `ZSET`). |
| `GET` | `/v1/tasks/:taskId/executions` | Return paginated execution history and logs from Cassandra. |

---

## 6. High-Level Design

```mermaid
flowchart LR
    Client["Client"] -->|"x-api-key + Rate Limit"| GW["API Gateway (:3000)"]
    GW --> TMS["Task Service (:3001)"]

    TMS -->|"1. Persist task (pending)"| PG[("PostgreSQL\n(Definitions & State)")]
    TMS -->|"2. If due soon (< 15m)"| Redis[("Redis ZSET\n(Score = Epoch Time)")]

    Relay["Relay\n(Look-ahead Batch)"] -->|"Query due in 15m"| PG
    Relay -->|"Stage execution IDs"| Redis

    Sched["Scheduler\n(Poll every 100ms)"] <-->|"Atomic Lua Pop"| Redis
    Sched -->|"Route by hash(tenant_id)"| MQ[["RabbitMQ\n(tasks.shard.0..3)"]]

    MQ -->|"Consume + Manual ACK"| Workers["Worker"]
    Workers <-->|"Optimistic Lock\n(version + 1)"| PG
    Workers -->|"HTTP Webhook +\nIdempotency-Key"| Target["Downstream Target"]
    Workers -->|"Execution Logs"| Cass[("Cassandra\n(Audit History)")]
```

See **[HLD.md](./HLD.md)** for the full High-Level Design, including state lifecycle, atomic Lua scheduling, crash recovery sequences, and storage scaling strategies.
