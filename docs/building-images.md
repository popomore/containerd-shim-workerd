# Building OCI App Images

`containerd-shim-workerd` runs JavaScript/TypeScript (bundled as ES Modules) and WebAssembly workloads packaged as standard OCI images using official OCI (`WORKDIR`, `ENTRYPOINT`, `PORT`) and Cloudflare `wrangler.json` conventions. Because `workerd` is shared on the host, a `FROM scratch` image containing only `/app` is typically **4–10 KiB**.

## 1. Directory Layout

Place application artifacts under your container `WORKDIR` (default `/app`):

```text
app/
├── wrangler.json   # Optional Cloudflare wrangler.json or wrangler.jsonc (validated against schemas/wrangler.schema.json)
├── index.js        # Entry ES Module (or worker.mjs)
├── assets/         # Optional static assets directory (served by workerd's native AssetsService)
└── add.wasm        # Optional WebAssembly module(s)
```

### `wrangler.json` / `wrangler.jsonc` (Optional, JSON-Schema Validated)

`containerd-shim-workerd` validates `wrangler.json` at container creation time against [`schemas/wrangler.schema.json`](../schemas/wrangler.schema.json):

```json
{
  "$schema": "./node_modules/wrangler/config-schema.json",
  "name": "hello-app",
  "main": "worker.mjs",
  "compatibility_date": "2026-01-01",
  "compatibility_flags": [],
  "assets": {
    "directory": "assets",
    "binding": "ASSETS"
  },
  "r2_buckets": [
    { "binding": "BLOBS", "bucket_name": "app-blobs" }
  ]
}
```

If `wrangler.json` is omitted, the shim resolves the entry module from standard OCI `ENTRYPOINT` / `CMD` (falling back to `index.js` or `worker.mjs`), defaults `compatibility_date` to `"2026-01-01"`, and reads the listen port from standard `PORT` env var (default `8080`).

> **Resource limits**: Configure memory limits in your Kubernetes Pod spec (`resources.limits.memory`), not in `wrangler.json`. containerd passes the limit to the shim via OCI `linux.resources.memory.limit` (defaulting to 32 MiB when unset).

## 2. Writing the `Dockerfile`

```dockerfile
FROM scratch
WORKDIR /app
COPY app /app
ENTRYPOINT ["/app/index.js"]
```

> **Why `ENTRYPOINT` is required**: containerd's CRI spec generator requires a non-empty `ENTRYPOINT`/`CMD` (or Pod `command`). `containerd-shim-workerd` also uses standard OCI `WORKDIR` and `ENTRYPOINT` to locate your app directory and entry module without custom annotations.

## 3. Building and Delivering the Image

```bash
# Build and push to a registry
docker build --platform linux/arm64 -t registry.example.com/apps/hello:v1 .
docker push registry.example.com/apps/hello:v1

# Or import locally into K3s (set imagePullPolicy: Never in Pod spec)
docker build --platform linux/arm64 -t local/workerd-hello:v1 .
docker save local/workerd-hello:v1 -o hello-v1.tar
sudo k3s ctr -n k8s.io images import hello-v1.tar
```
