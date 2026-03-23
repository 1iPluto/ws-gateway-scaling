import crypto from "crypto";
import type { Server as HttpServer, IncomingMessage } from "http";
import type { Socket } from "net";
import { WebSocket, WebSocketServer } from "ws";
import { validateTenant } from "./auth";
import { config } from "./config";
import { logger } from "./logger";
import { publishMessage, subscribeToRoom, unsubscribeFromRoom } from "./redis";
import type {
  AuthResult,
  ClientMessage,
  ClientMetadata,
  GatewayStats,
  RedisEnvelope,
  ServerMessage,
} from "./types";

// ─── In-memory State ──────────────────────────────────────────────────────────
//
// These Maps live in the Node.js process and represent *this instance's*
// slice of the total connection state.  Across N gateway instances the full
// picture is distributed — no single process holds it all.

/** connectionId → metadata for every socket owned by *this* instance */
const clients = new Map<string, ClientMetadata>();

/**
 * roomKey (`appId:roomId`) → Set of connectionIds on *this* instance.
 *
 * Kept separate from `clients` so we can broadcast to a room in O(|room|)
 * rather than scanning the entire `clients` map.
 */
const rooms = new Map<string, Set<string>>();

/**
 * roomKey → Redis channel handler registered for that room.
 * Stored so we can cleanly deregister when the last client leaves.
 */
const roomRedisHandlers = new Map<string, (ch: string, raw: string) => void>();

const startedAt = Date.now();

// ─── Helpers ──────────────────────────────────────────────────────────────────

function roomKey(appId: string, roomId: string): string {
  return `${appId}:${roomId}`;
}

/** Safe send — silently drops the frame if the socket is no longer OPEN. */
function safeSend(ws: WebSocket, message: ServerMessage): void {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(message));
  }
}

function now(): string {
  return new Date().toISOString();
}

// ─── Room Management ──────────────────────────────────────────────────────────

/**
 * Adds a client to the local room index and ensures a Redis subscription
 * exists for that room.  The Redis handler fans received messages out to every
 * locally connected socket in the room, excluding the original sender (to
 * avoid echo-back on the originating instance).
 */
async function joinRoom(client: ClientMetadata): Promise<void> {
  const key = roomKey(client.appId, client.roomId);

  if (!rooms.has(key)) {
    rooms.set(key, new Set());
  }
  rooms.get(key)!.add(client.connectionId);

  // Register the Redis subscription once per room per instance.
  if (!roomRedisHandlers.has(key)) {
    const handler = (_channel: string, raw: string) => {
      let envelope: RedisEnvelope;
      try {
        envelope = JSON.parse(raw) as RedisEnvelope;
      } catch {
        logger.error("Malformed Redis envelope — skipping", { raw });
        return;
      }

      const roomMembers = rooms.get(key);
      if (!roomMembers) return;

      for (const connId of roomMembers) {
        // Skip the originating socket on the originating instance to prevent
        // the sender from receiving their own message twice.
        const isSender =
          envelope.originInstanceId === config.instanceId &&
          envelope.originConnectionId === connId;
        if (isSender) continue;

        const member = clients.get(connId);
        if (member) safeSend(member.ws, envelope.message);
      }
    };

    roomRedisHandlers.set(key, handler);
    await subscribeToRoom(client.appId, client.roomId, handler);
  }
}

/**
 * Removes a client from the local room index.
 * Unsubscribes from Redis when the room becomes empty on this instance,
 * saving a subscription slot and avoiding unnecessary network traffic.
 */
async function leaveRoom(client: ClientMetadata): Promise<void> {
  const key = roomKey(client.appId, client.roomId);
  const members = rooms.get(key);
  if (!members) return;

  members.delete(client.connectionId);

  if (members.size === 0) {
    rooms.delete(key);

    const handler = roomRedisHandlers.get(key);
    if (handler) {
      roomRedisHandlers.delete(key);
      await unsubscribeFromRoom(client.appId, client.roomId, handler);
    }
  }
}

// ─── Connection Handler ───────────────────────────────────────────────────────

async function handleConnection(
  ws: WebSocket,
  req: IncomingMessage,
  auth: AuthResult
): Promise<void> {
  // auth.success is guaranteed true by the upgrade handler — these non-null
  // assertions are safe.
  const connectionId = crypto.randomUUID();
  const appId = auth.appId!;
  const userId = auth.userId!;
  const roomId = auth.roomId!;

  const client: ClientMetadata = {
    connectionId,
    appId,
    userId,
    roomId,
    connectedAt: new Date(),
    isAlive: true,
    ws,
  };

  clients.set(connectionId, client);
  await joinRoom(client);

  logger.info("Client connected", {
    connectionId,
    appId,
    userId,
    roomId,
    tenant: auth.tenant?.name,
    ip: req.socket.remoteAddress,
    totalConnections: clients.size,
  });

  // ── Welcome frame ────────────────────────────────────────────────────────
  safeSend(ws, {
    type: "system",
    payload: {
      message: "Connected to WS Gateway",
      connectionId,
      roomId,
      instanceId: config.instanceId,
    },
    timestamp: now(),
  });

  // ── Heartbeat ────────────────────────────────────────────────────────────
  // The server periodically sends WebSocket PING control frames (handled by
  // the heartbeat interval in server.ts).  When the client's TCP stack is
  // alive it automatically replies with a PONG frame — even browser clients
  // do this transparently.  We toggle `isAlive` here.
  ws.on("pong", () => {
    const c = clients.get(connectionId);
    if (c) c.isAlive = true;
  });

  // ── Incoming messages ────────────────────────────────────────────────────
  ws.on("message", async (data) => {
    let parsed: ClientMessage;
    try {
      parsed = JSON.parse(data.toString()) as ClientMessage;
    } catch {
      safeSend(ws, {
        type: "error",
        payload: { message: "Invalid JSON — all messages must be valid JSON objects." },
        timestamp: now(),
      });
      return;
    }

    // Application-level ping — allows clients that don't support WebSocket
    // control frames to test connectivity.
    if (parsed.type === "ping") {
      safeSend(ws, { type: "pong", payload: {}, timestamp: now() });
      return;
    }

    const outgoing: ServerMessage = {
      type: parsed.type === "broadcast" ? "broadcast" : "message",
      payload: parsed.payload,
      from: userId,
      roomId,
      timestamp: now(),
    };

    // Wrap in an envelope so every instance knows the origin.
    const envelope: RedisEnvelope = {
      originInstanceId: config.instanceId,
      originConnectionId: connectionId,
      appId,
      roomId,
      message: outgoing,
    };

    try {
      await publishMessage(appId, roomId, JSON.stringify(envelope));
    } catch (err) {
      logger.error("Failed to publish to Redis", {
        connectionId,
        error: String(err),
      });
      safeSend(ws, {
        type: "error",
        payload: { message: "Message could not be delivered. Please retry." },
        timestamp: now(),
      });
    }
  });

  // ── Disconnection ────────────────────────────────────────────────────────
  ws.on("close", async (code, reason) => {
    clients.delete(connectionId);
    await leaveRoom(client);

    logger.info("Client disconnected", {
      connectionId,
      appId,
      userId,
      roomId,
      code,
      reason: reason.toString(),
      totalConnections: clients.size,
    });
  });

  ws.on("error", (err) => {
    logger.error("WebSocket socket error", {
      connectionId,
      error: err.message,
    });
  });
}

// ─── Public API ───────────────────────────────────────────────────────────────

/**
 * Attaches a `WebSocketServer` (in noServer mode) to an existing HTTP server.
 *
 * Auth is enforced at the HTTP upgrade layer — invalid credentials never
 * reach the WebSocket handshake, so no partial state is created and the
 * rejected TCP socket is destroyed cleanly.
 */
export function initWebSocketServer(httpServer: HttpServer): WebSocketServer {
  const wss = new WebSocketServer({ noServer: true });

  httpServer.on("upgrade", (req, socket, head) => {
    const auth = validateTenant(req);
    const tcpSocket = socket as Socket;

    if (!auth.success) {
      logger.warn("Rejected WebSocket upgrade", {
        reason: auth.reason,
        ip: tcpSocket.remoteAddress,
      });
      socket.write(
        `HTTP/1.1 401 Unauthorized\r\n` +
          `Content-Type: text/plain\r\n` +
          `Connection: close\r\n` +
          `\r\n` +
          `${auth.reason ?? "Unauthorized"}`
      );
      socket.destroy();
      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      // Kick off our own handler directly — no need to emit 'connection'
      // because we already have the auth result in this closure.
      handleConnection(ws, req, auth).catch((err) => {
        logger.error("handleConnection threw unexpectedly", {
          error: String(err),
        });
        ws.terminate();
      });
    });
  });

  return wss;
}

/**
 * Starts the heartbeat interval.
 *
 * Every `intervalMs` milliseconds the server:
 *   1. Checks each socket's `isAlive` flag.
 *   2. If `false` — the client missed the previous ping — calls
 *      `socket.terminate()`, which immediately destroys the underlying TCP
 *      socket without a WebSocket close handshake.  This is the correct
 *      behaviour for zombie connections: `socket.close()` would wait for an
 *      acknowledgement that will never arrive, leaking the socket in
 *      CLOSE_WAIT indefinitely.
 *   3. Sets `isAlive = false` and sends a WebSocket PING control frame.
 *      The browser / ws client will reply with a PONG, resetting the flag.
 *
 * Returns the interval handle so the caller can `clearInterval` on shutdown.
 */
export function startHeartbeat(intervalMs: number): ReturnType<typeof setInterval> {
  return setInterval(() => {
    logger.debug("Heartbeat tick", { connections: clients.size });

    for (const [connectionId, client] of clients) {
      if (!client.isAlive) {
        logger.warn("Zombie connection detected — terminating", {
          connectionId,
          appId: client.appId,
          userId: client.userId,
          connectedAt: client.connectedAt.toISOString(),
        });
        client.ws.terminate();
        // The 'close' event handler will clean up clients / rooms maps.
        continue;
      }

      client.isAlive = false;
      client.ws.ping();
    }
  }, intervalMs);
}

/** Returns a snapshot of the current connection/room state for the /health endpoint. */
export function getStats(): GatewayStats {
  const roomSnapshot: Record<string, number> = {};
  for (const [key, members] of rooms) {
    roomSnapshot[key] = members.size;
  }

  return {
    instanceId: config.instanceId,
    totalConnections: clients.size,
    totalRooms: rooms.size,
    rooms: roomSnapshot,
    uptimeSeconds: Math.floor((Date.now() - startedAt) / 1000),
  };
}
