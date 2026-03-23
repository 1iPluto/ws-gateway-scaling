import http from "http";
import fs from "fs";
import path from "path";
import { config } from "./config";
import { logger } from "./logger";
import { connectRedis, disconnectRedis } from "./redis";
import { getStats, initWebSocketServer, startHeartbeat } from "./websocket";

// ─── HTTP Server ──────────────────────────────────────────────────────────────
//
// We use a plain Node.js `http.Server` rather than Express/Fastify to keep
// the dependency surface minimal and to demonstrate that the upgrade flow
// works at the raw HTTP level.  In production you would attach a framework
// here and expose the same /health route through it.

const server = http.createServer((req, res) => {
  if (req.method === "GET" && req.url === "/") {
    try {
      const htmlPath = path.join(__dirname, "../public/index.html");
      const html = fs.readFileSync(htmlPath, "utf-8");
      res.writeHead(200, { "Content-Type": "text/html" });
      res.end(html);
    } catch (err) {
      res.writeHead(500, { "Content-Type": "text/plain" });
      res.end("Demo UI not found");
    }
    return;
  }

  if (req.method === "GET" && req.url === "/health") {
    const stats = getStats();
    const body = JSON.stringify({ status: "ok", ...stats });
    res.writeHead(200, {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    });
    res.end(body);
    return;
  }

  // Every other HTTP request is rejected — this server exists solely to
  // handle WebSocket upgrades and the health probe.
  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not Found");
});

// ─── Bootstrap ────────────────────────────────────────────────────────────────

async function bootstrap(): Promise<void> {
  // 1. Establish Redis connections before accepting traffic.
  await connectRedis();

  // 2. Attach the WebSocket server (noServer mode — upgrade is handled inside).
  initWebSocketServer(server);

  // 3. Begin heartbeat loop.
  const heartbeatInterval = startHeartbeat(config.heartbeat.intervalMs);

  // 4. Start listening.
  await new Promise<void>((resolve) => {
    server.listen(config.port, resolve);
  });

  logger.info("WS Gateway is ready", {
    port: config.port,
    instanceId: config.instanceId,
    heartbeatIntervalMs: config.heartbeat.intervalMs,
    redisHost: config.redis.host,
    redisPort: config.redis.port,
  });

  // ── Graceful shutdown ──────────────────────────────────────────────────────
  //
  // On SIGTERM / SIGINT we:
  //   1. Stop the heartbeat so no new terminates fire mid-shutdown.
  //   2. Stop accepting new HTTP connections.
  //   3. Wait for in-flight HTTP requests to drain (server.close callback).
  //   4. Close Redis connections cleanly.
  //
  // Existing WebSocket connections will be cut when the server socket closes,
  // which is acceptable for a stateless gateway — clients reconnect
  // automatically via their retry logic.

  async function shutdown(signal: string): Promise<void> {
    logger.info(`Received ${signal} — shutting down`, {
      instanceId: config.instanceId,
    });

    clearInterval(heartbeatInterval);

    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });

    await disconnectRedis();

    logger.info("Shutdown complete");
    process.exit(0);
  }

  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT",  () => void shutdown("SIGINT"));

  process.on("uncaughtException", (err) => {
    logger.error("Uncaught exception", { error: err.message, stack: err.stack });
    process.exit(1);
  });

  process.on("unhandledRejection", (reason) => {
    logger.error("Unhandled promise rejection", { reason: String(reason) });
    process.exit(1);
  });
}

bootstrap().catch((err: unknown) => {
  // eslint-disable-next-line no-console
  console.error("Fatal error during bootstrap:", err);
  process.exit(1);
});
