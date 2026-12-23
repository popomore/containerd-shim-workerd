# Architecture

`containerd-shim-workerd` is a `containerd` Runtime v2 shim written in Rust that executes Kubernetes Pods as isolated V8 Isolates inside shared, unmodified [`workerd`](https://github.com/cloudflare/workerd) processes using Dynamic Worker Loader.

It is designed to coexist alongside `runc` / `crun` inside standard K3s / Kubernetes clusters without replacing `containerd` or implementing a custom CRI server.

## High-Level Architecture

```mermaid
flowchart TB
    K3s["K3s / Kubelet"] -->|CRI gRPC| Containerd["containerd v2"]
    Containerd -->|"RuntimeClass: default"| RuncShim["containerd-shim-runc-v2"]
    Containerd -->|"RuntimeClass: workerd\n(TTRPC over Unix Socket)"| WorkerdShim["containerd-shim-workerd-v1\n(Shared across multiple Pods)"]

    subgraph ShimCore["Rust Shared Shim (shim-core)"]
        TaskMgr["Task State Machine\n(Logical Lifecycle & Events)"]
        BundleLoader["OCI & wrangler.json(c) Loader\n(Lazy On-Demand Module Fetch)"]
        NetFactory["RAII Pod NetNS Socket Factory\n(setns + Drop Host Restore)"]
        NetProxy["Inbound HTTP/WS Proxy & Pooled Outbound\n(hickory-resolver + hyper-util H1/H2)"]
        LogRouter["Log Multiplexer\n(PodTailWorker -> CRI stdout/stderr FIFOs)"]
        PoolSup["Workerd Process Supervisor\n(UDS IPC & Crash Recovery)"]
    end

    WorkerdShim --> TaskMgr
    TaskMgr --> BundleLoader
    TaskMgr --> NetProxy
    NetProxy --> NetFactory
    TaskMgr --> PoolSup
    PoolSup --> LogRouter

    subgraph WorkerdProc["Vanilla workerd (--experimental)"]
        HostWorker["Host Dispatcher Worker\n(workerLoader + AssetsService + ClusterBucket R2)"]
        I1["Isolate: Pod A (JS)"]
        I2["Isolate: Pod B (JS/WS)"]
        I3["Isolate: Pod C (Wasm)"]
        HostWorker -->|"env.LOADER.get(id, async)"| I1
        HostWorker -->|"env.LOADER.get(id, async)"| I2
        HostWorker -->|"env.LOADER.get(id, async)"| I3
    end

    PoolSup -->|"unix:workerd.sock\n(Control & Data Plane)"| HostWorker
    HostWorker -->|"unix:outbound.sock\n(globalOutbound & Lazy Bundle)"| NetProxy
    HostWorker -->|"Structured JSON Logs"| LogRouter
```

## Key Design Decisions

1. **Shared Shim Daemon (`workerd-shared-pool`)**:
   - In `Shim::start_shim`, a constant grouping ID ensures all Pods scheduled under `runtimeClassName: workerd` connect to a single `containerd-shim-workerd-v1` process over a shared TTRPC Unix socket.
   - Planned evolution: migrate to containerd 2.0 **Sandbox API** to separate the lightweight `containerd-shim-workerd-v1` CLI from a long-lived `workerd-manager` daemon (inspired by `containerd/runwasi` Shared Mode and `kuasar`).

2. **Native Pod IP, Pooled Outbound & CNI Networking Without `/pause` Processes**:
   - A dedicated RAII socket-factory thread (`netns.rs`) enters a Pod's CNI Network Namespace (`CLONE_NEWNET`) only for the microsecond `socket()` / `bind()` syscall and strictly restores the host NetNS via a `Drop` guard before handing non-blocking file descriptors to Tokio's async reactor.
   - **Inbound**: Per-Pod `TcpListener`s bound inside each Pod's CNI NetNS stream HTTP and WebSocket (`101 Upgrade`) traffic over `unix:workerd.sock` (zero host TCP ports exposed).
   - **Outbound**: `workerd`'s `globalOutbound` routes Isolate egress over `unix:outbound.sock` to per-Pod `hickory-resolver` instances (parsing OCI `/etc/resolv.conf` + `/etc/hosts`) and per-Pod `hyper-util` HTTP/1.1 Keep-Alive & ALPN HTTP/2 connection pools dialing inside the Pod's CNI NetNS.

3. **Unmodified `workerd` + Lazy On-Demand Loader & Persistent R2**:
   - The shim embeds its internal Host Dispatcher (`crates/shim-core/src/runtime/dispatcher.js`) and `config.capnp`, materializing runtime sockets under `/run/containerd-shim-workerd/pid-<pid>/` (mode `0700`) with a per-boot 256-bit Bearer token passed via environment variable (never written to disk).
   - JS/Wasm modules are loaded **lazily on first request** (or after V8 Isolate LRU eviction) via `env.LOADER.get(key, async () => ...)` from the mounted OCI `rootfs`, so neither Rust nor the Dispatcher V8 Heap retains duplicate source strings.
   - Static assets use `workerd`'s native `AssetsService`, and `r2_buckets` use `workerd`'s native `ClusterBucket` (`/workerd/r2.js`) backed by persistent `/var/lib/containerd-shim-workerd` (`WORKERD_R2_DIR`) and scoped by `<k8s_namespace>/<bucket_name>` across Pod restarts and rollouts.

4. **Crash Detection & Recovery**:
   - A background supervisor polls the `workerd` child process. On unexpected exit, it supports two policies:
     - `Resync` (default): restarts `workerd` and replays all `Running` worker registrations.
     - `FailFast`: marks affected tasks as `Stopped(137)` and emits `TaskExit` events for Kubernetes controllers to reconcile.

## OCI App Artifact Convention

Minimal `FROM scratch` OCI images carry application code under `/app`:

```dockerfile
FROM scratch
COPY app /app
ENTRYPOINT ["/app/index.js"]
```

```text
/app/
├── wrangler.json          # Optional Cloudflare wrangler.json / wrangler.jsonc (JSON-Schema validated)
├── index.js               # ES Module entrypoint
├── assets/                # Optional static assets (served via workerd native AssetsService)
└── add.wasm               # Optional WebAssembly module(s)
```
