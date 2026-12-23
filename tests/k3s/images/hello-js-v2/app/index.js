export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") {
      return new Response("ok\n", { status: 200 });
    }
    return Response.json({
      version: "v2",
      app: env.APP_NAME || "hello-js",
      pod: env.POD_NAME || "unknown",
      configMsg: env.CONFIG_MSG || "",
      hasSecret: Boolean(env.API_SECRET),
      path: url.pathname,
    });
  },
};
