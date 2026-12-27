import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Run the actual dispatcher routing code with an instrumented Loader, not V8.
const source = (await readFile(new URL("../crates/shim-core/src/runtime/dispatcher.js", import.meta.url), "utf8"))
  .replace('import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";',
    "class DurableObject {} class WorkerEntrypoint {}");
const { default: dispatcher } = await import("data:text/javascript;base64," + Buffer.from(source).toString("base64"));
const token = "test-token";
const workerSpec = { generation: 1, mainModule: "index.js", modules: { "index.js": "export default {};" } };
const control = (id, method, body) => new Request("http://shim/_shim/workers/" + id, {
  method, headers: { authorization: "Bearer " + token }, ...(body ? { body: JSON.stringify(body) } : {})
});
const invoke = (id, env) => dispatcher.fetch(new Request("http://shim/", { headers: { "x-workerd-task-id": id } }), env, {});
function fixture() {
  const calls = [];
  const named = new Map();
  const stub = (config) => ({ getEntrypoint: () => ({ fetch: async () => {
    await config;
    return new Response("ok");
  } }) });
  const env = { SHIM_CONTROL_TOKEN: token, LOADER: {
    get(key, factory) {
      calls.push(["get", key]);
      if (!named.has(key)) named.set(key, stub(factory()));
      return named.get(key);
    },
    load(config) {
      calls.push(["load", config]);
      return stub(config);
    }
  } };
  return { env, calls };
}

test("only an opted-in stateless route uses unnamed workers", async () => {
  const { env, calls } = fixture();
  for (const [id, spec] of [
    ["normal", workerSpec],
    ["uncached", { ...workerSpec, uncachedIsolate: true }],
    ["durable", { ...workerSpec, uncachedIsolate: true, durableObjects: [{ binding: "STATE", className: "State" }] }]
  ]) {
    assert.equal((await dispatcher.fetch(control(id, "PUT", spec), env, {})).status, 200);
    assert.equal((await invoke(id, env)).status, 200);
    assert.equal((await invoke(id, env)).status, 200);
    assert.equal((await dispatcher.fetch(control(id, "DELETE"), env, {})).status, 200);
    assert.equal((await invoke(id, env)).status, 503);
  }
  assert.deepEqual(calls.map(c => c[0]), ["get", "get", "load", "load", "get", "get"]);
  assert.deepEqual(calls.filter(c => c[0] === "get").map(c => c[1]), ["normal:g1", "normal:g1", "durable:g1", "durable:g1"]);
  assert.equal(calls[2][1].modules["index.js"].js, workerSpec.modules["index.js"]);
});

test("route deletion during uncached lazy bundle read prevents new isolate", async () => {
  const { env, calls } = fixture();
  let finish;
  let started;
  const reading = new Promise(resolve => { started = resolve; });
  env.SHIM_OUTBOUND = { fetch: () => {
    started();
    return new Promise(resolve => { finish = resolve; });
  } };
  await dispatcher.fetch(control("race", "PUT", { generation: 1, uncachedIsolate: true }), env, {});
  const pending = invoke("race", env);
  await reading;
  await dispatcher.fetch(control("race", "DELETE"), env, {});
  finish(Response.json(workerSpec));
  assert.equal((await pending).status, 503);
  assert.equal(calls.length, 0);
});
