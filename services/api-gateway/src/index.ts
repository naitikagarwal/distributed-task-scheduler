import Fastify from "fastify";
import { redis } from "../../../packages/shared/src/clients";

const app = Fastify({ logger: true });
const TASK_SERVICE_URL = process.env.TASK_SERVICE_URL || "http://localhost:3001";
const API_KEY = process.env.API_KEY || "dev-secret-key";
const RATE_LIMIT_MAX = 60; // max 60 requests per minute per IP

app.all("/v1/tasks*", async (req, reply) => {
  // 1. Authentication check
  if (req.headers["x-api-key"] !== API_KEY) {
    return reply.code(401).send({ error: "Unauthorized: invalid or missing x-api-key" });
  }

  // 2. Redis rate limiting (per IP, 60-second window)
  const rateKey = `ratelimit:${req.ip}`;
  const count = await redis.incr(rateKey);
  if (count === 1) await redis.expire(rateKey, 60);
  if (count > RATE_LIMIT_MAX) {
    return reply.code(429).send({ error: "Too Many Requests" });
  }

  // 3. Forward request to task-service
  const targetUrl = `${TASK_SERVICE_URL}${req.url}`;
  const hasBody = req.method !== "GET" && req.method !== "DELETE";

  const upstream = await fetch(targetUrl, {
    method: req.method,
    headers: { "Content-Type": "application/json" },
    body: hasBody && req.body ? JSON.stringify(req.body) : null,
  });

  const data = await upstream.text();
  return reply
    .code(upstream.status)
    .header("Content-Type", upstream.headers.get("content-type") || "application/json")
    .send(data);
});

app.listen({ port: 3000, host: "0.0.0.0" }).catch((err) => {
  app.log.error(err);
  process.exit(1);
});