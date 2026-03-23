import type { IncomingMessage } from "http";
import { URL } from "url";
import type { AuthResult, TenantConfig } from "./types";
import { logger } from "./logger";

// ─── Mock Tenant Registry ─────────────────────────────────────────────────────
//
// In a real deployment this map would be replaced by an async lookup against
// a database (Postgres, DynamoDB, etc.) or a short-lived cache backed by one.
// The interface is intentionally designed to be easy to swap: `validateTenant`
// is the single seam that callers depend on.

const TENANT_REGISTRY: Record<string, TenantConfig> = {
  "tenant-alpha": {
    name: "Alpha Corp",
    apiKey: "key-alpha-secret-001",
    allowedOrigins: ["https://alpha.example.com"],
  },
  "tenant-beta": {
    name: "Beta Inc",
    apiKey: "key-beta-secret-002",
    allowedOrigins: ["https://beta.example.com"],
  },
  "tenant-gamma": {
    name: "Gamma LLC",
    apiKey: "key-gamma-secret-003",
  },
};

// ─── Validation ───────────────────────────────────────────────────────────────

/**
 * Validates an incoming HTTP upgrade request against the tenant registry.
 *
 * Expected query-string parameters:
 *   - `appId`   — the tenant identifier
 *   - `apiKey`  — the tenant's secret key
 *   - `roomId`  — the logical room to join (defaults to "default")
 *   - `userId`  — a client-supplied user identifier (defaults to "anonymous")
 *
 * Returns a discriminated union so callers never need to inspect raw strings:
 *   `{ success: true,  appId, userId, roomId, tenant }` — allow
 *   `{ success: false, reason }`                         — deny
 *
 * NOTE: `reason` is intentionally vague — never expose internal registry
 * details to unauthenticated clients.
 */
export function validateTenant(req: IncomingMessage): AuthResult {
  try {
    // `req.url` is a relative path, so we fabricate a base origin for the URL
    // constructor — only the query-string part is used.
    const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "localhost"}`);

    const appId = url.searchParams.get("appId");
    const apiKey = url.searchParams.get("apiKey");
    const userId = url.searchParams.get("userId") ?? "anonymous";
    const roomId = url.searchParams.get("roomId") ?? "default";

    if (!appId) {
      return { success: false, reason: "Missing required parameter: appId" };
    }
    if (!apiKey) {
      return { success: false, reason: "Missing required parameter: apiKey" };
    }

    const tenant = TENANT_REGISTRY[appId];

    if (!tenant) {
      logger.warn("Connection attempt for unknown tenant", {
        appId,
        ip: req.socket.remoteAddress,
      });
      // Return generic message — don't confirm whether the appId exists
      return { success: false, reason: "Unauthorized" };
    }

    // Timing-safe comparison would be ideal for a production system.
    // `crypto.timingSafeEqual` requires equal-length Buffers — adding that
    // here would complicate the example without changing the architectural
    // point, so we use a strict equality check for clarity.
    if (tenant.apiKey !== apiKey) {
      logger.warn("Invalid API key supplied", {
        appId,
        ip: req.socket.remoteAddress,
      });
      return { success: false, reason: "Unauthorized" };
    }

    return { success: true, appId, userId, roomId, tenant };
  } catch (err) {
    logger.error("Unexpected error in auth layer", { error: String(err) });
    return { success: false, reason: "Internal error" };
  }
}
