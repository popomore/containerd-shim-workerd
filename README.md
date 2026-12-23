# containerd-shim-workerd

A high-density Serverless `containerd` Runtime v2 shim in Rust that runs Kubernetes Pods as isolated V8 Isolates inside shared, unmodified [`workerd`](https://github.com/cloudflare/workerd) processes via Dynamic Worker Loader.

Designed to coexist alongside `runc` / `crun` in standard K3s / Kubernetes clusters without replacing containerd or CRI.

## Naming & Specifications

| Item | Convention |
| :--- | :--- |
| GitHub Repository | `popomore/containerd-shim-workerd` |
| Rust Package | `containerd-shim-workerd` |
| Shim Binary | `containerd-shim-workerd-v1` |
| containerd Runtime Type | `io.containerd.workerd.v1` |
| Kubernetes RuntimeClass | `workerd` |
| Shared Manager Daemon | `workerd-manager` (planned Sandbox API split) |

## Repository Layout

- `crates/shim-core/` — Platform-agnostic core engine (OCI bundle & JS/Wasm artifact loader, logical Task state machine, memory pool admission budget, per-Pod HTTP ingress proxy, structured log demultiplexer, and `workerd` process supervisor).
- `crates/containerd-shim-workerd/` — `containerd-shim-workerd-v1` binary (`containerd-shim` Runtime v2 TTRPC server on Linux with shared Shim grouping, Pod NetNS `setns` listener binding, and CRI stdout FIFO log streaming, plus local `demo`/`serve` dev modes on macOS & Linux).
- `workerd-host/` — Unmodified `workerd --experimental` configuration (`config.capnp`) and Host Dispatcher Worker (`dispatcher.js`) powered by `workerLoader` binding (`env.LOADER.get`).
- `examples/` — Minimal OCI bundle example (`examples/hello-js`) and K3s `RuntimeClass` + `Deployment` manifest (`examples/k3s-runtimeclass.yaml`).
- `tests/k3s/` — End-to-end K3s verification images (`hello-js:v1`, `hello-js:v2`, `hello-wasm:v1`) and manifests.
- `docs/` — [Architecture Design](docs/architecture.md) and [K3s Verification Report](docs/k3s-verification.md).

## Quickstart

### 1. Run unit & integration tests (macOS or Linux)
```bash
cargo test
```

### 2. Run local multi-Pod shared Shim demo
```bash
cargo run -p containerd-shim-workerd -- demo
```

### 3. Run against a local unmodified `workerd` binary
```bash
WORKERD_BIN=$(which workerd) cargo run -p containerd-shim-workerd -- demo --real-workerd
```

### 4. K3s / containerd v2 Drop-in Configuration (Linux ARM64)
Place the Linux `containerd-shim-workerd-v1` and `workerd` binaries in `/usr/local/bin/`, copy `workerd-host/*` to `/opt/workerd-shim/`, and add a drop-in config under `/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/workerd.toml`:

```toml
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.workerd]
  runtime_type = "io.containerd.workerd.v1"
  runtime_path = "/usr/local/bin/containerd-shim-workerd-v1"
```

Then restart `k3s` and apply `examples/k3s-runtimeclass.yaml`.

## License

Apache-2.0
