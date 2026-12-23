// Host Dispatcher Worker running inside vanilla `workerd --experimental`.
// Uses `env.LOADER` (Dynamic Worker Loader) to manage multiple Pod Workers
// inside a shared V8 Isolate pool, backed by workerd's native AssetsService
// and native ClusterBucket (/workerd/r2.js) without modifying workerd source code.

import { WorkerEntrypoint } from "cloudflare:workers";

const HEADER_TASK_ID = "x-workerd-task-id";
const HEADER_TARGET_URL = "x-workerd-target-url";
const CONTROL_PREFIX = "/_shim/";
const PATH_HEALTH = "/_shim/health";
const WORKER_ROUTE_RE = /^\/_shim\/workers\/([^/]+)$/;
const OUTBOUND_ORIGIN = "http://shim-outbound";
const ASSETS_ORIGIN = "http://assets";
const DEFAULT_COMPATIBILITY_DATE = "2026-01-01";
const DEFAULT_MAIN_MODULE = "index.js";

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
    // Explicit `{ js: source }` supports both `.js` and `.mjs` entrypoints
    modules[name] = { js: source };
  }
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
 * Thin per-Pod AssetWorker proxy delegating to workerd's native `AssetsService`
 * via per-task symlinks under `<runtime_dir>/assets/<taskId>`.
 */
export class AssetProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    if (!taskId) return new Response("assets unavailable", { status: 503 });

    const url = new URL(request.url);
    let decodedReqPath;
    try {
      decodedReqPath = decodeURIComponent(url.pathname);
    } catch {
      return new Response("bad request", { status: 400 });
    }
    if (decodedReqPath.includes("\0") || decodedReqPath.split("/").includes("..")) {
      return new Response("forbidden", { status: 403 });
    }

    const encodedTaskId = encodeURIComponent(taskId);
    const pathname = url.pathname.endsWith("/") ? `${url.pathname}index.html` : url.pathname;
    const targetUrl = new URL(`${ASSETS_ORIGIN}/${encodedTaskId}${pathname}${url.search}`);

    let normalizedDecoded;
    try {
      normalizedDecoded = decodeURIComponent(targetUrl.pathname);
    } catch {
      return new Response("bad request", { status: 400 });
    }
    if (
      !targetUrl.pathname.startsWith(`/${encodedTaskId}/`) ||
      !normalizedDecoded.startsWith(`/${taskId}/`) ||
      normalizedDecoded.split("/").includes("..")
    ) {
      return new Response("forbidden", { status: 403 });
    }

    return this.env.NATIVE_ASSETS.fetch(new Request(targetUrl, request));
  }
}

/**
 * Per-Pod `globalOutbound` proxy forwarding dynamic Worker `fetch()` calls to the
 * Rust Shim's `outbound.sock` Unix socket so DNS resolution and TCP dialing run
 * inside the Pod's CNI Network Namespace (preserving CoreDNS & NetworkPolicy).
 */
export class OutboundProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    if (!taskId) return new Response("outbound unavailable", { status: 503 });
    const headers = new Headers(request.headers);
    headers.set(HEADER_TASK_ID, taskId);
    headers.set(HEADER_TARGET_URL, request.url);
    const proxyReq = new Request(`${OUTBOUND_ORIGIN}/`, new Request(request, { headers }));
    return this.env.SHIM_OUTBOUND.fetch(proxyReq);
  }
}

/**
 * Tail Worker attached to each dynamic Pod Isolate to capture `console.*`
 * output and uncaught exceptions into the Pod's `kubectl logs` stream.
 */
export class PodTailWorker extends WorkerEntrypoint {
  async tail(events) {
    const taskId = this.ctx.props?.taskId;
    if (!taskId) return;
    for (const event of events || []) {
      for (const log of event.logs || []) {
        const msg = (log.message || [])
          .map((m) => (typeof m === "string" ? m : JSON.stringify(m)))
          .join(" ");
        emitLog(taskId, log.level || "info", msg);
      }
      for (const exc of event.exceptions || []) {
        emitLog(taskId, "error", `${exc.name || "Error"}: ${exc.message || String(exc)}`);
      }
    }
  }
}

/**
 * Thin key-prefixed R2Bucket proxy delegating to workerd's native `ClusterBucket`
 * + bundled `/workerd/r2.js` implementation, isolated by a stable `<namespace>/<bucket>`
 * scope that persists across Pod restarts and rolling updates.
 */
export class R2Proxy extends WorkerEntrypoint {
  #prefix() {
    const { scope, taskId, binding } = this.ctx.props || {};
    if (scope) return `${scope}/`;
    return `${taskId}/${binding}/`;
  }

  #key(k) {
    return `${this.#prefix()}${String(k).replace(/^\/+/, "")}`;
  }

  async head(key) {
    return this.env.NATIVE_R2.head(this.#key(key));
  }

  async get(key, options) {
    return this.env.NATIVE_R2.get(this.#key(key), options);
  }

  async put(key, value, options) {
    return this.env.NATIVE_R2.put(this.#key(key), value, options);
  }

  async delete(key) {
    const keys = Array.isArray(key) ? key.map((k) => this.#key(k)) : this.#key(key);
    return this.env.NATIVE_R2.delete(keys);
  }

  async list(options = {}) {
    const base = this.#prefix();
    const res = await this.env.NATIVE_R2.list({
      ...options,
      prefix: `${base}${options.prefix || ""}`,
    });
    return {
      ...res,
      objects: (res.objects || []).map((o) => ({
        ...o,
        key: o.key.startsWith(base) ? o.key.slice(base.length) : o.key,
      })),
    };
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 1. Control Plane API (called only by Rust Shared Shim)
    if (url.pathname.startsWith(CONTROL_PREFIX)) {
      if (!checkControlAuth(request, env)) {
        return new Response("unauthorized", { status: 401 });
      }

      if (url.pathname === PATH_HEALTH && request.method === "GET") {
        return Response.json({
          status: "ok",
          activeWorkers: registry.size,
        });
      }

      const match = url.pathname.match(WORKER_ROUTE_RE);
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
    const taskId = request.headers.get(HEADER_TASK_ID);
    if (!taskId) {
      return new Response("missing X-Workerd-Task-Id header", { status: 400 });
    }

    const spec = registry.get(taskId);
    if (!spec) {
      return new Response(`worker not found for task ${taskId}`, { status: 503 });
    }

    const cacheKey = `${taskId}:g${spec.generation}`;
    const worker = env.LOADER.get(cacheKey, async () => {
      // Load JS & Wasm modules lazily from the Rust Shim over `unix:outbound.sock`
      // only on cold start (or after LRU Isolate eviction) so neither Rust nor
      // `dispatcher.js` keeps duplicate multi-MB source strings in memory.
      let payload = spec;
      if (!payload.modules || Object.keys(payload.modules).length === 0) {
        const bundleResp = await env.SHIM_OUTBOUND.fetch(
          `${OUTBOUND_ORIGIN}/_shim/bundle/${encodeURIComponent(taskId)}`,
          {
            headers: {
              authorization: `Bearer ${env.SHIM_CONTROL_TOKEN || ""}`,
            },
          }
        );
        if (!bundleResp.ok) {
          throw new Error(
            `failed to lazy-load bundle for ${taskId}: HTTP ${bundleResp.status}`
          );
        }
        payload = await bundleResp.json();
      }

      const workerEnv = { ...(spec.env || {}) };
      if (spec.assetsBinding && ctx?.exports?.AssetProxy) {
        workerEnv[spec.assetsBinding] = ctx.exports.AssetProxy({ props: { taskId } });
      }
      if (Array.isArray(spec.r2Buckets) && ctx?.exports?.R2Proxy) {
        for (const item of spec.r2Buckets) {
          workerEnv[item.binding] = ctx.exports.R2Proxy({
            props: { taskId, binding: item.binding, scope: item.scope },
          });
        }
      }
      const workerConfig = {
        compatibilityDate: spec.compatibilityDate || DEFAULT_COMPATIBILITY_DATE,
        compatibilityFlags: spec.compatibilityFlags || [],
        mainModule: spec.mainModule || DEFAULT_MAIN_MODULE,
        modules: buildModules(payload),
        env: workerEnv,
      };
      if (ctx?.exports?.PodTailWorker) {
        workerConfig.tails = [ctx.exports.PodTailWorker({ props: { taskId } })];
      }
      if (ctx?.exports?.OutboundProxy) {
        workerConfig.globalOutbound = ctx.exports.OutboundProxy({ props: { taskId } });
      }
      return workerConfig;
    });

    try {
      const forwardedHeaders = new Headers(request.headers);
      forwardedHeaders.delete(HEADER_TASK_ID);
      const forwardedReq = new Request(request, { headers: forwardedHeaders });
      const resp = await worker.getEntrypoint().fetch(forwardedReq);
      emitLog(taskId, "info", `${request.method} ${url.pathname} -> ${resp.status}`);
      return resp;
    } catch (err) {
      emitLog(taskId, "error", `worker invocation failed: ${err?.message || err}`);
      return new Response(`worker error: ${err?.message || err}`, { status: 502 });
    }
  },
};
