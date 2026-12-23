// Host Dispatcher Worker running inside vanilla `workerd --experimental`.
// Uses `env.LOADER` (Dynamic Worker Loader) to manage multiple Pod Workers
// inside a shared V8 Isolate pool without modifying workerd source code.

import { WorkerEntrypoint } from "cloudflare:workers";

/** @type {Map<string, any>} */
const registry = new Map();

function emitLog(taskId, level, message) {
  // Structured JSON log line captured by Rust Shim LogRouter for `kubectl logs`
  console.log(
    JSON.stringify({
      __shim_log: true,
      task_id: taskId,
      level,
      ts: new Date().toISOString(),
      msg: message,
    })
  );
}

function checkControlAuth(request, env) {
  const expected = env.SHIM_CONTROL_TOKEN;
  if (!expected) return true;
  const auth = request.headers.get("authorization") || "";
  return auth === `Bearer ${expected}`;
}

function buildModules(spec) {
  const modules = {};
  for (const [name, source] of Object.entries(spec.modules || {})) {
    // Explicit `{ js: source }` supports both `.js` and `.mjs` entrypoints (e.g. `worker.mjs`)
    modules[name] = { js: source };
  }
  // Decode base64-encoded Wasm modules if present
  for (const [name, b64] of Object.entries(spec.wasmModules || {})) {
    const binStr = atob(b64);
    const bytes = new Uint8Array(binStr.length);
    for (let i = 0; i < binStr.length; i++) {
      bytes[i] = binStr.charCodeAt(i);
    }
    modules[name] = { wasm: bytes };
  }
  return modules;
}

/**
 * Loopback WorkerEntrypoint injected as `env.ASSETS` into dynamic workers
 * that declare `workerd.shim/assets-dir`. Proxies static asset fetches to the
 * shim's internal loopback asset server.
 */
export class AssetProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    const internalAddr = this.env.SHIM_INTERNAL_ADDR;
    if (!taskId || !internalAddr) {
      return new Response("assets service unavailable", { status: 503 });
    }
    const url = new URL(request.url);
    const targetUrl = `http://${internalAddr}/_internal/assets/${encodeURIComponent(taskId)}${url.pathname}`;
    return this.env.SHIM_INTERNAL.fetch(targetUrl, {
      method: request.method === "HEAD" ? "HEAD" : "GET",
      headers: {
        authorization: `Bearer ${this.env.SHIM_CONTROL_TOKEN || ""}`,
      },
    });
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 1. Control Plane API (called only by Rust Shared Shim)
    if (url.pathname.startsWith("/_shim/")) {
      if (!checkControlAuth(request, env)) {
        return new Response("unauthorized", { status: 401 });
      }

      if (url.pathname === "/_shim/health" && request.method === "GET") {
        return Response.json({
          status: "ok",
          activeWorkers: registry.size,
        });
      }

      const match = url.pathname.match(/^\/_shim\/workers\/([^/]+)$/);
      if (match) {
        const taskId = decodeURIComponent(match[1]);

        if (request.method === "PUT") {
          const spec = await request.json();
          registry.set(taskId, spec);
          emitLog(taskId, "info", `registered worker generation=${spec.generation}`);
          return Response.json({ ok: true, taskId, generation: spec.generation });
        }

        if (request.method === "DELETE") {
          const existed = registry.delete(taskId);
          emitLog(taskId, "info", "evicted worker route");
          return Response.json({ ok: true, existed });
        }
      }

      return new Response("not found", { status: 404 });
    }

    // 2. Data Plane Dispatch (forwarded by Pod Sandbox Network Proxy)
    const taskId = request.headers.get("x-workerd-task-id");
    if (!taskId) {
      return new Response("missing X-Workerd-Task-Id header", { status: 400 });
    }

    const spec = registry.get(taskId);
    if (!spec) {
      return new Response(`worker not found for task ${taskId}`, { status: 503 });
    }

    const cacheKey = `${taskId}:g${spec.generation}`;
    const worker = env.LOADER.get(cacheKey, () => {
      const workerEnv = { ...(spec.env || {}) };
      if (spec.hasAssets && ctx?.exports?.AssetProxy) {
        workerEnv.ASSETS = ctx.exports.AssetProxy({ props: { taskId } });
      }
      return {
        compatibilityDate: spec.compatibilityDate || "2026-01-01",
        compatibilityFlags: spec.compatibilityFlags || [],
        mainModule: spec.mainModule || "index.js",
        modules: buildModules(spec),
        env: workerEnv,
        // Block default outbound internet access when policy denies it
        globalOutbound: spec.allowOutbound === false ? null : undefined,
      };
    });

    try {
      const forwardedHeaders = new Headers(request.headers);
      forwardedHeaders.delete("x-workerd-task-id");
      const forwardedReq = new Request(request.url, {
        method: request.method,
        headers: forwardedHeaders,
        body: request.body,
      });
      const resp = await worker.getEntrypoint().fetch(forwardedReq);
      emitLog(taskId, "info", `${request.method} ${url.pathname} -> ${resp.status}`);
      return resp;
    } catch (err) {
      emitLog(taskId, "error", `worker invocation failed: ${err?.message || err}`);
      return new Response(`worker error: ${err?.message || err}`, { status: 502 });
    }
  },
};
