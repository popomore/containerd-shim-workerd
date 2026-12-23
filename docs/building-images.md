# Building OCI App Images

`containerd-shim-workerd` runs JavaScript/TypeScript (bundled as ES Modules) and WebAssembly workloads packaged as standard OCI images. Because `workerd` is shared on the host, application images do not need a Linux rootfs, OS libraries, or a Node.js runtime—a `FROM scratch` image containing only `/app` is typically **4–10 KiB**.

## 1. Directory Layout

Place all application artifacts under `/app` inside the image:

```text
app/
├── worker.manifest.json   # Optional runtime configuration
├── index.js               # Required ES Module entrypoint (default: index.js)
└── add.wasm               # Optional WebAssembly module(s)
```

### `index.js`

Export a standard WinterCG / Cloudflare Workers `fetch` handler:

```javascript
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") {
      return new Response("ok\n", { status: 200 });
    }
    return Response.json({
      app: env.APP_NAME || "hello",
      path: url.pathname,
    });
  },
};
```

> **TypeScript**: Bundle TypeScript into ES Module JavaScript before copying into `/app` (for example with `esbuild src/index.ts --bundle --format=esm --outfile=app/index.js`).

### `worker.manifest.json` (Optional)

If omitted, `containerd-shim-workerd` defaults to `mainModule: "index.js"`, `compatibilityDate: "2026-01-01"`, `memoryLimitMb: 32`, and `allowOutbound: false`.

```json
{
  "mainModule": "index.js",
  "compatibilityDate": "2026-01-01",
  "compatibilityFlags": [],
  "memoryLimitMb": 32,
  "allowOutbound": false
}
```

| Field | Default | Description |
| :--- | :--- | :--- |
| `mainModule` | `"index.js"` | Entry ES Module path relative to `/app`. |
| `compatibilityDate` | `"2026-01-01"` | `workerd` runtime compatibility date. |
| `compatibilityFlags` | `[]` | Optional `workerd` flags (e.g. `["nodejs_compat"]`). |
| `memoryLimitMb` | `32` | Logical memory budget used when OCI `resources.limits.memory` is unset. |
| `allowOutbound` | `false` | When `false`, sets `globalOutbound: null` to block outbound `fetch()`. |

## 2. Adding WebAssembly (Rust → Wasm)

Compile your Rust library to `wasm32-unknown-unknown` and place the `.wasm` file under `/app`:

```bash
rustup target add wasm32-unknown-unknown
cargo build --target wasm32-unknown-unknown --release
cp target/wasm32-unknown-unknown/release/my_module.wasm app/add.wasm
```

Import and instantiate it from `app/index.js`:

```javascript
import addWasm from "./add.wasm";

const instance = new WebAssembly.Instance(addWasm);

export default {
  async fetch(request) {
    const sum = instance.exports.add(19, 23);
    return Response.json({ sum });
  },
};
```

See [tests/k3s/images/hello-wasm/](../tests/k3s/images/hello-wasm/) for a complete working example.

## 3. Writing the `Dockerfile`

```dockerfile
FROM scratch
COPY app /app
ENTRYPOINT ["/app/index.js"]
```

> **Why `ENTRYPOINT` is required**: Even though `containerd-shim-workerd` loads `/app` into `workerd` instead of executing a Linux binary, containerd's CRI spec generator rejects containers that specify neither an image `ENTRYPOINT`/`CMD` nor a Pod `command` (`failed to generate spec: no command specified`). Including `ENTRYPOINT ["/app/index.js"]` satisfies CRI validation cleanly so Pod manifests do not need an explicit `command`.

## 4. Building and Delivering the Image

### Push to an OCI Registry

```bash
# Build for the target node architecture (e.g. linux/arm64)
docker build --platform linux/arm64 -t registry.example.com/apps/hello:v1 .
docker push registry.example.com/apps/hello:v1
```

For multi-architecture clusters (`amd64` + `arm64`):

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -t registry.example.com/apps/hello:v1 --push .
```

### Local Import into K3s (No Registry Required)

```bash
docker build --platform linux/arm64 -t local/workerd-hello:v1 .
docker save local/workerd-hello:v1 -o hello-v1.tar
sudo k3s ctr -n k8s.io images import hello-v1.tar
```

When using a locally imported image in Kubernetes, set `imagePullPolicy: Never` and reference the full image name (e.g. `docker.io/local/workerd-hello:v1`).
