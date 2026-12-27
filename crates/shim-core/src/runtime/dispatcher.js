// Host Dispatcher Worker running inside vanilla `workerd --experimental`.
// Uses `env.LOADER` (Dynamic Worker Loader) to manage multiple Pod Workers
// inside a shared V8 Isolate pool, backed by workerd's native AssetsService,
// native ClusterBucket (/workerd/r2.js), and SQLite-backed Durable Object
// Facets without modifying workerd source code.

import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const HEADER_TASK_ID = "x-workerd-task-id";
const HEADER_TARGET_URL = "x-workerd-target-url";
const HEADER_DO_TASK_ID = "x-workerd-do-task-id";
const HEADER_DO_CLASS = "x-workerd-do-class";
const HEADER_DO_KEY = "x-workerd-do-key";
const CONTROL_PREFIX = "/_shim/";
const PATH_HEALTH = "/_shim/health";
const WORKER_ROUTE_RE = /^\/_shim\/workers\/([^/]+)$/;
const OUTBOUND_ORIGIN = "http://shim-outbound";
const ASSETS_ORIGIN = "http://assets";
const DEFAULT_COMPATIBILITY_DATE = "2026-01-01";
const DEFAULT_MAIN_MODULE = "index.js";
const SHIM_DO_ENTRY_MODULE = "__shim_do_entry.mjs";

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

function buildDoWrapperModule(mainModule) {
  const importPath = `./${mainModule.replace(/^\.\//, "")}`;
  return `
import * as userMod from ${JSON.stringify(importPath)};
export * from ${JSON.stringify(importPath)};

class DurableObjectId {
  constructor(str, name) {
    this._s = str;
    if (name !== undefined) this.name = name;
  }
  toString() { return this._s; }
  equals(other) { return String(other) === this._s; }
}

class DurableObjectStub {
  constructor(id, rpc, className) {
    this.id = id;
    this.name = id?.name;
    this._rpc = rpc;
    this._className = className;
  }
  fetch(input, init) {
    const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
    const headers = new Headers(req.headers);
    headers.set(${JSON.stringify(HEADER_DO_CLASS)}, this._className);
    headers.set(${JSON.stringify(HEADER_DO_KEY)}, String(this.id));
    return this._rpc.fetch(new Request(req, { headers }));
  }
}

class DurableObjectNamespace {
  constructor(rpc, className) {
    this._rpc = rpc;
    this._className = className;
  }
  idFromName(name) {
    return new DurableObjectId("name:" + String(name), String(name));
  }
  idFromString(id) {
    return new DurableObjectId(String(id));
  }
  newUniqueId() {
    return new DurableObjectId("uniq:" + crypto.randomUUID());
  }
  get(id) {
    const objId = typeof id === "string" ? new DurableObjectId(id) : id;
    return new DurableObjectStub(objId, this._rpc, this._className);
  }
  getByName(name) {
    return this.get(this.idFromName(name));
  }
}

function wrapEnv(env) {
  if (!env || !env.__SHIM_DO_RPC || !env.__SHIM_DO_BINDINGS) return env;
  const wrapped = Object.create(env);
  const bindings = JSON.parse(env.__SHIM_DO_BINDINGS);
  for (const { binding, className } of bindings) {
    wrapped[binding] = new DurableObjectNamespace(env.__SHIM_DO_RPC, className);
  }
  return wrapped;
}

export default {
  fetch(request, env, ctx) {
    const wrappedEnv = wrapEnv(env);
    const handler = userMod.default;
    if (typeof handler === "function") {
      return new handler(ctx, wrappedEnv).fetch(request);
    }
    return handler.fetch(request, wrappedEnv, ctx);
  },
};
`;
}

function matchesRunWorkerFirst(pathname, runWorkerFirst) {
  if (runWorkerFirst === undefined || runWorkerFirst === null || runWorkerFirst === true) {
    return true;
  }
  if (runWorkerFirst === false) {
    return false;
  }
  if (Array.isArray(runWorkerFirst)) {
    for (const pattern of runWorkerFirst) {
      if (typeof pattern !== "string") continue;
      if (pattern.endsWith("/*")) {
        const prefix = pattern.slice(0, -1); // keep trailing '/'
        if (pathname.startsWith(prefix) || pathname === prefix.slice(0, -1)) return true;
      } else if (pathname === pattern) {
        return true;
      }
    }
    return false;
  }
  return true;
}

async function buildDynamicWorkerConfig(taskId, spec, env, ctx) {
  // Load JS & Wasm modules lazily from the Rust Shim over `unix:outbound.sock`
  // on a cold start or each uncached dispatch, so neither Rust nor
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

  const modules = buildModules(payload);
  const workerEnv = { ...(spec.env || {}) };
  if (spec.assetsBinding && ctx?.exports?.AssetProxy) {
    workerEnv[spec.assetsBinding] = ctx.exports.AssetProxy({
      props: {
        taskId,
        notFoundHandling: spec.assetsNotFoundHandling || "none",
      },
    });
  }
  if (Array.isArray(spec.r2Buckets) && ctx?.exports?.R2Proxy) {
    for (const item of spec.r2Buckets) {
      workerEnv[item.binding] = ctx.exports.R2Proxy({
        props: { taskId, binding: item.binding, scope: item.scope },
      });
    }
  }

  let mainModule = spec.mainModule || DEFAULT_MAIN_MODULE;
  if (Array.isArray(spec.durableObjects) && spec.durableObjects.length > 0 && ctx?.exports?.DoNamespaceProxy) {
    modules[SHIM_DO_ENTRY_MODULE] = { js: buildDoWrapperModule(mainModule) };
    mainModule = SHIM_DO_ENTRY_MODULE;
    workerEnv.__SHIM_DO_BINDINGS = JSON.stringify(
      spec.durableObjects.map((d) => ({ binding: d.binding, className: d.className }))
    );
    workerEnv.__SHIM_DO_RPC = ctx.exports.DoNamespaceProxy({
      props: {
        taskId,
        scopes: Object.fromEntries(spec.durableObjects.map((d) => [d.className, d.scope])),
      },
    });
  }

  const workerConfig = {
    compatibilityDate: spec.compatibilityDate || DEFAULT_COMPATIBILITY_DATE,
    compatibilityFlags: spec.compatibilityFlags || [],
    mainModule,
    modules,
    env: workerEnv,
  };
  if (ctx?.exports?.PodTailWorker) {
    workerConfig.tails = [ctx.exports.PodTailWorker({ props: { taskId } })];
  }
  if (ctx?.exports?.OutboundProxy) {
    workerConfig.globalOutbound = ctx.exports.OutboundProxy({ props: { taskId } });
  }
  return workerConfig;
}

// Named stubs may remain cached by the native loader after route deletion.
// A stateless task may opt out of this cache. Never store an RPC stub across
// request lifetimes, and never use unnamed workers for Durable Object facets.
function loadDynamicWorker(taskId, spec, env, ctx) {
  const cacheKey = `${taskId}:g${spec.generation}`;
  return env.LOADER.get(cacheKey, () => buildDynamicWorkerConfig(taskId, spec, env, ctx));
}

/**
 * Thin per-Pod AssetWorker proxy delegating to workerd's native `AssetsService`
 * via per-task symlinks under `<runtime_dir>/assets/<taskId>`.
 */
export class AssetProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    if (!taskId) return new Response("assets unavailable", { status: 503 });
    const notFoundHandling = this.ctx.props?.notFoundHandling || "none";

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

    const resp = await this.env.NATIVE_ASSETS.fetch(new Request(targetUrl, request));
    if (
      resp.status === 404 &&
      notFoundHandling === "single-page-application" &&
      (request.method === "GET" || request.method === "HEAD")
    ) {
      const spaUrl = new URL(`${ASSETS_ORIGIN}/${encodedTaskId}/index.html`);
      return this.env.NATIVE_ASSETS.fetch(new Request(spaUrl, { method: request.method }));
    }
    return resp;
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
 * Routes dynamic Worker Durable Object stub `fetch()` calls into the host's
 * SQLite-enabled `PodDurableObjectSupervisor` keyed by `<scope>:<objectKey>`.
 */
export class DoNamespaceProxy extends WorkerEntrypoint {
  async fetch(request) {
    const taskId = this.ctx.props?.taskId;
    const scopes = this.ctx.props?.scopes || {};
    const className = request.headers.get(HEADER_DO_CLASS);
    const objectKey = request.headers.get(HEADER_DO_KEY);
    if (!taskId || !className || !objectKey) {
      return new Response("invalid durable object request", { status: 400 });
    }
    const scope = scopes[className] || `${taskId}/${className}`;
    const supervisorId = this.env.SUPERVISOR.idFromName(`${scope}:${objectKey}`);
    const stub = this.env.SUPERVISOR.get(supervisorId);

    const headers = new Headers(request.headers);
    headers.delete(HEADER_DO_KEY);
    headers.set(HEADER_DO_TASK_ID, taskId);
    headers.set(HEADER_DO_CLASS, className);
    return stub.fetch(new Request(request, { headers }));
  }
}

/**
 * Host Supervisor Durable Object that materializes each dynamic Pod Worker's
 * Durable Object class inside an isolated SQLite-backed Durable Object Facet.
 */
export class PodDurableObjectSupervisor extends DurableObject {
  async fetch(request) {
    const taskId = request.headers.get(HEADER_DO_TASK_ID);
    const className = request.headers.get(HEADER_DO_CLASS);
    if (!taskId || !className) {
      return new Response("missing durable object routing headers", { status: 400 });
    }
    const spec = registry.get(taskId);
    if (!spec) {
      return new Response(`worker not found for task ${taskId}`, { status: 503 });
    }

    const headers = new Headers(request.headers);
    headers.delete(HEADER_DO_TASK_ID);
    headers.delete(HEADER_DO_CLASS);
    const cleanReq = new Request(request, { headers });

    const facet = this.ctx.facets.get("do", () => ({
      class: loadDynamicWorker(taskId, spec, this.env, this.ctx).getDurableObjectClass(className),
    }));
    return facet.fetch(cleanReq);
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

    try {
      const forwardedHeaders = new Headers(request.headers);
      forwardedHeaders.delete(HEADER_TASK_ID);
      const forwardedReq = new Request(request, { headers: forwardedHeaders });

      // Serve static assets first when `assets.run_worker_first` is false or
      // an array of path patterns that does not match the request path.
      if (
        spec.assetsHasDir &&
        !matchesRunWorkerFirst(url.pathname, spec.assetsRunWorkerFirst) &&
        ctx?.exports?.AssetProxy
      ) {
        const assetProxy = ctx.exports.AssetProxy({
          props: {
            taskId,
            notFoundHandling: spec.assetsNotFoundHandling || "none",
          },
        });
        const assetResp = await assetProxy.fetch(forwardedReq.clone());
        if (assetResp.status !== 404 || spec.assetsNotFoundHandling === "single-page-application") {
          emitLog(taskId, "info", `${request.method} ${url.pathname} -> ${assetResp.status}`);
          return assetResp;
        }
      }

      let worker;
      if (spec.uncachedIsolate === true && !(spec.durableObjects?.length > 0)) {
        const config = await buildDynamicWorkerConfig(taskId, spec, env, ctx);
        // The route may have been deleted or replaced during the bundle read.
        if (registry.get(taskId) !== spec) {
          return new Response("worker route changed", { status: 503 });
        }
        worker = env.LOADER.load(config);
      } else {
        worker = loadDynamicWorker(taskId, spec, env, ctx);
      }
      const resp = await worker.getEntrypoint().fetch(forwardedReq);
      emitLog(taskId, "info", `${request.method} ${url.pathname} -> ${resp.status}`);
      return resp;
    } catch (err) {
      emitLog(taskId, "error", `worker invocation failed: ${err?.message || err}`);
      return new Response(`worker error: ${err?.message || err}`, { status: 502 });
    }
  },
};
