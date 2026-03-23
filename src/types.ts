import type { WebSocket } from "ws";

// ─── Tenant / Auth ────────────────────────────────────────────────────────────

export interface TenantConfig {
  /** Human-readable display name */
  name: string;
  /** Secret key the client must supply */
  apiKey: string;
  /** Optional CORS / origin allowlist (not enforced here, illustrative) */
  allowedOrigins?: string[];
}

export interface AuthResult {
  success: boolean;
  appId?: string;
  userId?: string;
  roomId?: string;
  tenant?: TenantConfig;
  /** Human-readable rejection reason — never leak internal details to clients */
  reason?: string;
}

// ─── Client / Connection ──────────────────────────────────────────────────────

export interface ClientMetadata {
  /** UUID generated at connection time */
  connectionId: string;
  appId: string;
  roomId: string;
  userId: string;
  connectedAt: Date;
  /**
   * Heartbeat liveness flag.
   * Set to `false` before each ping; restored to `true` on pong receipt.
   * Connections that remain `false` are terminated as zombies.
   */
  isAlive: boolean;
  ws: WebSocket;
}

// ─── Wire Messages ────────────────────────────────────────────────────────────

/** Shape of messages the client sends to the gateway */
export interface ClientMessage {
  /** "message" = directed to room, "broadcast" = fan-out to all room members */
  type: "message" | "broadcast" | "ping";
  payload: unknown;
}

/** Shape of messages the gateway sends to clients */
export interface ServerMessage {
  type: "message" | "broadcast" | "system" | "error" | "pong";
  payload: unknown;
  from?: string;
  roomId?: string;
  timestamp: string;
}

// ─── Redis Pub/Sub Envelope ───────────────────────────────────────────────────

/**
 * Envelope wrapping a ServerMessage when it travels through Redis.
 * The instanceId + connectionId pair lets the receiving instance decide
 * whether to skip the originating socket (to avoid echo back to sender).
 */
export interface RedisEnvelope {
  originInstanceId: string;
  originConnectionId: string;
  appId: string;
  roomId: string;
  message: ServerMessage;
}

// ─── Metrics ─────────────────────────────────────────────────────────────────

export interface GatewayStats {
  instanceId: string;
  totalConnections: number;
  totalRooms: number;
  rooms: Record<string, number>;
  uptimeSeconds: number;
}
