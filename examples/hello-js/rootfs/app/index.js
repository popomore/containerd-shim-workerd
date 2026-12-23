export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") {
      return new Response("ok\n", { status: 200 });
    }

    return Response.json({
      app: env.APP_NAME || "hello-js",
      greeting: env.GREETING || "Hello!",
      path: url.pathname,
      hasSecret: Boolean(env.SECRET_TOKEN),
    });
  },
};
