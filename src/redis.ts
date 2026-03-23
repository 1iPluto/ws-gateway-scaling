import Redis from "ioredis";
import { config } from "./config";
import { logger } from "./logger";

// ─── Connection Setup ─────────────────────────────────────────────────────────
//
// Redis's pub/sub protocol requires a *dedicated* connection:  once a client
// enters subscribe mode it can only issue SUBSCRIBE / UNSUBSCRIBE / PING — it
// can no longer run PUBLISH or any other command.  We therefore maintain two
// separate ioredis instances:
//
//   publisher  — used exclusively for PUBLISH
//   subscriber — used exclusively for SUBSCRIBE / UNSUBSCRIBE
//
// This is a well-known pattern and the reason you will see two TCP connections
// to Redis per gateway instance in a production metrics dashboard.

const baseOptions = {
  host: config.redis.host,
  port: config.redis.port,
  password: config.redis.password,
  lazyConnect: true,             // don't auto-connect on construction
  retryStrategy: config.redis.retryStrategy,
  enableReadyCheck: true,
  maxRetriesPerRequest: null,    // keep retrying on connection failures
};

export const publisher = new Redis(baseOptions);
export const subscriber = new Redis(baseOptions);

// ─── Subscriber Dispatch ──────────────────────────────────────────────────────
//
// We maintain a single Map<channel, Set<handler>> rather than calling
// subscriber.on("message", ...) multiple times.  This gives O(1) dispatch
// and lets us unsubscribe from Redis when the last handler for a channel
// is removed — saving bandwidth and CPU on the Redis server.

type ChannelHandler = (channel: string, rawMessage: string) => void;

const channelHandlers = new Map<string, Set<ChannelHandler>>();

subscriber.on("message", (channel: string, rawMessage: string) => {
  const handlers = channelHandlers.get(channel);
  if (!handlers) return;
  for (const handler of handlers) {
    handler(channel, rawMessage);
  }
});

subscriber.on("error", (err) =>
  logger.error("Redis subscriber error", { error: err.message })
);
publisher.on("error", (err) =>
  logger.error("Redis publisher error", { error: err.message })
);

// ─── Channel Naming ───────────────────────────────────────────────────────────

/**
 * Deterministic channel name for a tenant + room pair.
 *
 * Pattern:  ws:msg:{appId}:{roomId}
 * Example:  ws:msg:tenant-alpha:lobby
 *
 * Using a structured prefix makes it trivial to set Redis keyspace
 * notifications or to monitor traffic with `redis-cli MONITOR | grep ws:msg`.
 */
export function channelFor(appId: string, roomId: string): string {
  return `ws:msg:${appId}:${roomId}`;
}

// ─── Public API ───────────────────────────────────────────────────────────────

/**
 * Publish a raw JSON string to a tenant/room channel.
 * Called by the WebSocket layer when a client sends a message.
 */
export async function publishMessage(
  appId: string,
  roomId: string,
  payload: string
): Promise<void> {
  const channel = channelFor(appId, roomId);
  await publisher.publish(channel, payload);
}

/**
 * Register a handler that will be called whenever a message arrives on the
 * channel for `appId:roomId`.  Subscribes to Redis on the first handler.
 */
export async function subscribeToRoom(
  appId: string,
  roomId: string,
  handler: ChannelHandler
): Promise<void> {
  const channel = channelFor(appId, roomId);

  if (!channelHandlers.has(channel)) {
    // First subscriber for this channel — tell Redis we want messages.
    channelHandlers.set(channel, new Set());
    await subscriber.subscribe(channel);
    logger.info("Subscribed to Redis channel", { channel });
  }

  channelHandlers.get(channel)!.add(handler);
}

/**
 * Deregister a handler.  Unsubscribes from Redis when the last handler for
 * a channel is removed, keeping our subscription list lean.
 */
export async function unsubscribeFromRoom(
  appId: string,
  roomId: string,
  handler: ChannelHandler
): Promise<void> {
  const channel = channelFor(appId, roomId);
  const handlers = channelHandlers.get(channel);
  if (!handlers) return;

  handlers.delete(handler);

  if (handlers.size === 0) {
    channelHandlers.delete(channel);
    await subscriber.unsubscribe(channel);
    logger.info("Unsubscribed from Redis channel", { channel });
  }
}

// ─── Lifecycle ────────────────────────────────────────────────────────────────

export async function connectRedis(): Promise<void> {
  await Promise.all([publisher.connect(), subscriber.connect()]);
  logger.info("Redis connections established", {
    host: config.redis.host,
    port: config.redis.port,
  });
}

export async function disconnectRedis(): Promise<void> {
  await Promise.all([publisher.quit(), subscriber.quit()]);
  logger.info("Redis connections closed");
}
