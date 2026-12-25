import { pgPool, redis, connectRabbitMQ, cassandraClient } from "./clients";

async function main() {
  const pgRes = await pgPool.query("SELECT NOW()");
  console.log("Postgres OK:", pgRes.rows[0].now);

  const redisPong = await redis.ping();
  console.log("Redis OK:", redisPong);

  const { connection, channel } = await connectRabbitMQ();
  console.log("RabbitMQ OK");
  await channel.close();
  await connection.close();

  await cassandraClient.connect();
  console.log("Cassandra OK");

  await cassandraClient.shutdown();
  await pgPool.end();
  redis.disconnect();
}

main().catch((err) => {
  console.error("Connection failed:", err);
  process.exit(1);
});