// Host Dispatcher Worker running inside vanilla `workerd --experimental`.
// Uses `env.LOADER` (Dynamic Worker Loader) to manage multiple Pod Workers
// inside a shared V8 Isolate pool without modifying workerd source code.

import { WorkerEntrypoint, RpcTarget } from "cloudflare:workers";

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
 * that declare `workerd.shim/assets-dir`.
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

/**
 * Loopback WorkerEntrypoint injected as `globalOutbound` when `allowOutbound: true`.
 * Forwards outbound fetches through the shim's Pod-aware outbound proxy (supporting CoreDNS).
 */
export class OutboundProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    const internalAddr = this.env.SHIM_INTERNAL_ADDR;
    if (!taskId || !internalAddr) {
      return new Response("outbound proxy unavailable", { status: 503 });
    }
    const headers = new Headers(request.headers);
    headers.set("authorization", `Bearer ${this.env.SHIM_CONTROL_TOKEN || ""}`);
    headers.set("x-target-url", request.url);
    headers.set("x-target-method", request.method);
    const targetUrl = `http://${internalAddr}/_internal/outbound/${encodeURIComponent(taskId)}`;
    return this.env.SHIM_INTERNAL.fetch(targetUrl, {
      method: "POST",
      headers,
      body: request.method === "GET" || request.method === "HEAD" ? undefined : request.body,
    });
  }
}

class R2ObjectBodyProxy extends RpcTarget {
  #response;
  constructor(key, size, etag, response) {
    super();
    this.key = key;
    this.size = size;
    this.etag = etag;
    this.httpMetadata = {};
    this.#response = response;
  }
  get body() {
    return this.#response ? this.#response.body : null;
  }
  async arrayBuffer() {
    return this.#response ? await this.#response.arrayBuffer() : new ArrayBuffer(0);
  }
  async text() {
    return this.#response ? await this.#response.text() : "";
  }
  async json() {
    return JSON.parse(await this.text());
  }
}

/**
 * Loopback WorkerEntrypoint injected as R2-compatible bindings (e.g. `env.BLOBS`)
 * backed by the Pod's PVC mount on the shim host.
 */
export class R2Proxy extends WorkerEntrypoint {
  #endpoint(key) {
    const { taskId, binding } = this.ctx.props || {};
    const internalAddr = this.env.SHIM_INTERNAL_ADDR;
    const encodedKey = String(key)
      .replace(/^\/+/, "")
      .split("/")
      .map(encodeURIComponent)
      .join("/");
    return `http://${internalAddr}/_internal/r2/${encodeURIComponent(taskId)}/${encodeURIComponent(binding)}/${encodedKey}`;
  }

  #authHeaders(extra = {}) {
    return {
      authorization: `Bearer ${this.env.SHIM_CONTROL_TOKEN || ""}`,
      ...extra,
    };
  }

  async head(key) {
    const resp = await this.env.SHIM_INTERNAL.fetch(this.#endpoint(key), {
      method: "HEAD",
      headers: this.#authHeaders(),
    });
    if (resp.status === 404) return null;
    if (!resp.ok) throw new Error(`R2 head failed: HTTP ${resp.status}`);
    const size = Number(resp.headers.get("content-length") || 0);
    const etag = resp.headers.get("etag") || "";
    return { key, size, etag, httpMetadata: {} };
  }

  async get(key, options) {
    const extra = {};
    if (options?.range) {
      const r = options.range;
      if (typeof r.offset === "number" && typeof r.length === "number") {
        extra.range = `bytes=${r.offset}-${r.offset + r.length - 1}`;
      } else if (typeof r.offset === "number") {
        extra.range = `bytes=${r.offset}-`;
      }
    }
    const resp = await this.env.SHIM_INTERNAL.fetch(this.#endpoint(key), {
      method: "GET",
      headers: this.#authHeaders(extra),
    });
    if (resp.status === 404) return null;
    if (!resp.ok) throw new Error(`R2 get failed: HTTP ${resp.status}`);
    const size = Number(resp.headers.get("content-length") || 0);
    const etag = resp.headers.get("etag") || "";
    return new R2ObjectBodyProxy(key, size, etag, resp);
  }

  async put(key, value) {
    const resp = await this.env.SHIM_INTERNAL.fetch(this.#endpoint(key), {
      method: "PUT",
      headers: this.#authHeaders(),
      body: value,
    });
    if (!resp.ok) throw new Error(`R2 put failed: HTTP ${resp.status}`);
    const size = Number(resp.headers.get("content-length") || 0);
    const etag = resp.headers.get("etag") || "";
    return { key, size, etag, httpMetadata: {} };
  }

  async delete(key) {
    const keys = Array.isArray(key) ? key : [key];
    for (const k of keys) {
      await this.env.SHIM_INTERNAL.fetch(this.#endpoint(k), {
        method: "DELETE",
        headers: this.#authHeaders(),
      });
    }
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
      if (Array.isArray(spec.r2Bindings) && ctx?.exports?.R2Proxy) {
        for (const binding of spec.r2Bindings) {
          workerEnv[binding] = ctx.exports.R2Proxy({ props: { taskId, binding } });
        }
      }
      const globalOutbound =
        spec.allowOutbound && ctx?.exports?.OutboundProxy
          ? ctx.exports.OutboundProxy({ props: { taskId } })
          : null;
      return {
        compatibilityDate: spec.compatibilityDate || "2026-01-01",
        compatibilityFlags: spec.compatibilityFlags || [],
        mainModule: spec.mainModule || "index.js",
        modules: buildModules(spec),
        env: workerEnv,
        globalOutbound,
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
