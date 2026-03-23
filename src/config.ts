import crypto from "crypto";
import dotenv from "dotenv";

dotenv.config();

function requirePositiveInt(raw: string | undefined, fallback: number): number {
  const parsed = parseInt(raw ?? "", 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export const config = {
  /** TCP port the HTTP/WS server listens on */
  port: requirePositiveInt(process.env.PORT, 3000),

  /**
   * Unique identifier for this gateway process.
   * Critical for the Redis pub/sub fanout logic — each instance tags its
   * published messages with this ID so remote instances can re-broadcast
   * without echoing the message back to the original sender.
   */
  instanceId:
    process.env.INSTANCE_ID ||
    `instance-${crypto.randomUUID().slice(0, 8)}`,

  redis: {
    host: process.env.REDIS_HOST ?? "localhost",
    port: requirePositiveInt(process.env.REDIS_PORT, 6379),
    password: process.env.REDIS_PASSWORD || undefined,
    /** ioredis reconnect back-off: cap at 3 s */
    retryStrategy: (times: number) => Math.min(times * 150, 3000),
  },

  heartbeat: {
    /**
     * How often (ms) the server pings every connected socket.
     * Clients that miss a ping are terminated, freeing memory immediately.
     */
    intervalMs: requirePositiveInt(process.env.HEARTBEAT_INTERVAL_MS, 30_000),
  },
} as const;
