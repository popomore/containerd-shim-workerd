import addWasm from "./add.wasm";

const instance = new WebAssembly.Instance(addWasm);

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") {
      return new Response("ok\n", { status: 200 });
    }
    const a = Number(url.searchParams.get("a") || 19);
    const b = Number(url.searchParams.get("b") || 23);
    const sum = instance.exports.add(a, b);
    return Response.json({
      runtime: "workerd-wasm",
      pod: env.POD_NAME || "unknown",
      a,
      b,
      sum,
    });
  },
};
