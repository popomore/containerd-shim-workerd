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
        BundleLoader["OCI Bundle Loader\n(JS/Wasm + ConfigMap/Secret)"]
        NetProxy["Pod Sandbox Network Proxy\n(setns into Pod CNI NetNS)"]
        LogRouter["Log Multiplexer\n(CRI stdout FIFO per container)"]
        PoolSup["Workerd Process Supervisor\n(Health & Crash Recovery)"]
    end

    WorkerdShim --> TaskMgr
    TaskMgr --> BundleLoader
    TaskMgr --> NetProxy
    TaskMgr --> PoolSup
    PoolSup --> LogRouter

    subgraph WorkerdProc["Vanilla workerd (--experimental)"]
        HostWorker["Host Dispatcher Worker\n(env.LOADER / workerLoader binding)"]
        I1["Isolate: Pod A (JS)"]
        I2["Isolate: Pod B (JS)"]
        I3["Isolate: Pod C (Wasm)"]
        HostWorker -->|"env.LOADER.get(id)"| I1
        HostWorker -->|"env.LOADER.get(id)"| I2
        HostWorker -->|"env.LOADER.get(id)"| I3
    end

    PoolSup -->|"Control Plane HTTP\n(register / evict / health)"| HostWorker
    NetProxy -->|"Data Plane HTTP\n(X-Workerd-Task-Id)"| HostWorker
    HostWorker -->|"Structured JSON Logs"| LogRouter
```

## Key Design Decisions

1. **Shared Shim Daemon (`workerd-shared-pool`)**:
   - In `Shim::start_shim`, a constant grouping ID ensures all Pods scheduled under `runtimeClassName: workerd` connect to a single `containerd-shim-workerd-v1` process over a shared TTRPC Unix socket.
   - Planned evolution: migrate to containerd 2.0 **Sandbox API** to separate the lightweight `containerd-shim-workerd-v1` CLI from a long-lived `workerd-manager` daemon (inspired by `containerd/runwasi` Shared Mode and `kuasar`).

2. **Native Pod IP & CNI Networking Without `/pause` Processes**:
   - When containerd creates a Pod Sandbox (`io.kubernetes.cri.container-type = "sandbox"`), the shim records the CNI-provisioned network namespace path (`/var/run/netns/cni-...`) keyed by `sandbox_id` without spawning a `/pause` OS process.
   - When the app container starts, the shim looks up the Pod's CNI NetNS via `io.kubernetes.cri.sandbox-id`, enters it briefly on a dedicated short-lived OS thread (`setns(CLONE_NEWNET)`), binds `0.0.0.0:<containerPort>`, and hands the `TcpListener` fd back to the host Tokio runtime.
   - This preserves full Kubernetes `PodIP`, `ClusterIP Service`, CoreDNS, Ingress, and Kubelet HTTP `readinessProbe` / `livenessProbe` compatibility.

3. **Unmodified `workerd` + Embedded Dynamic Worker Loader**:
   - The shim embeds its internal Host Dispatcher (`crates/shim-core/src/dispatcher.js`) via `include_str!` and generates `config.capnp` dynamically at startup under `/run/containerd-shim-workerd/` (mode `0700`) with a per-boot random 256-bit Bearer token.
   - It then supervises `workerd serve --experimental <runtime_dir>/config.capnp` with the `workerLoader` binding (`env.LOADER`), exposing local control-plane endpoints (`PUT /_shim/workers/{id}`, `DELETE /_shim/workers/{id}`, `GET /_shim/health`).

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
