import "dotenv/config";
import { Pool } from "pg";
import Redis from "ioredis";
import amqp from "amqplib";
import { Client as CassandraClient } from "cassandra-driver";

export const pgPool = new Pool({
  connectionString: process.env.DATABASE_URL,
});

export const redis = new Redis(process.env.REDIS_URL || "redis://localhost:6379");

export async function connectRabbitMQ() {
  const url = process.env.RABBITMQ_URL || "amqp://scheduler:scheduler_pass@localhost:5672";
  const connection = await amqp.connect(url);
  const channel = await connection.createChannel();
  return { connection, channel };
}

export const cassandraClient = new CassandraClient({
  contactPoints: [process.env.CASSANDRA_CONTACT_POINTS || "127.0.0.1"],
  localDataCenter: process.env.CASSANDRA_DATACENTER || "datacenter1",
  keyspace: process.env.CASSANDRA_KEYSPACE || "scheduler_logs",
});