<h1 align="center">containerd-shim-workerd</h1>

`containerd-shim-workerd` is an open-source `containerd` Runtime v2 shim written in Rust. It runs lightweight Kubernetes Pods as isolated V8 Isolates inside shared, unmodified [`workerd`](https://github.com/cloudflare/workerd) processes using Dynamic Worker Loader—maximizing deployment density while coexisting alongside `runc` and `crun` in standard K3s and Kubernetes clusters.

## Highlights

- **Shared Shim and shared V8 runtime.** Multiple Kubernetes Pods reuse a single `containerd-shim-workerd-v1` daemon and a shared `workerd` process, eliminating per-Pod OS process and runtime overhead.
- **Native Kubernetes networking.** Enters each Pod's CNI Network Namespace (`setns`) to bind per-Pod HTTP ingress listeners without spawning `/pause` processes, keeping `PodIP`, `ClusterIP Service`, CoreDNS, Ingress, and HTTP `readinessProbe` / `livenessProbe` working out of the box.
- **Unmodified `workerd` engine.** Uses vanilla `workerd --experimental` with the `workerLoader` binding (`env.LOADER`) to dynamically load, hot-swap, and isolate JavaScript ES Modules and WebAssembly modules.
- **Standard OCI delivery and Kubernetes config.** Reuses containerd's native OCI image store (`FROM scratch` app bundles are ~4–6 KiB), injects `ConfigMap` and `Secret` bindings, and demultiplexes structured Worker logs into CRI stdout FIFOs for `kubectl logs`.
- **Automatic crash recovery.** Supervises the shared `workerd` process and detects unexpected exits, supporting automatic restart with live task resynchronization (`Resync`) or strict fail-fast exit signaling (`FailFast`).
- **Coexists with traditional containers.** Selects workloads via Kubernetes `RuntimeClass` (`workerd`) so complex services stay on `runc` / `crun` while lightweight HTTP and Wasm services run at high density on the same node.

## Install on K3s

Requires Linux (verified on `arm64` Ubuntu Noble with K3s `v1.36.5+k3s1` and containerd `v2.3.4`).

1. Build `containerd-shim-workerd-v1` for Linux and install it alongside an unmodified `workerd` binary:
   ```bash
   cargo build --release -p containerd-shim-workerd
   sudo install -m 0755 target/release/containerd-shim-workerd-v1 /usr/local/bin/containerd-shim-workerd-v1
   sudo mkdir -p /opt/workerd-shim
   sudo cp workerd-host/config.capnp workerd-host/dispatcher.js /opt/workerd-shim/
   ```
2. Add a non-invasive containerd v3 drop-in config at `/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/workerd.toml`:
   ```toml
   [plugins."io.containerd.cri.v1.runtime".containerd.runtimes.workerd]
     runtime_type = "io.containerd.workerd.v1"
     runtime_path = "/usr/local/bin/containerd-shim-workerd-v1"
   ```
3. Restart K3s and apply the sample `RuntimeClass` and `Deployment`:
   ```bash
   sudo systemctl restart k3s
   kubectl apply -f examples/k3s-runtimeclass.yaml
   ```

## Local development

`shim-core` is platform-agnostic and runs on both macOS and Linux without a Kubernetes cluster:

```bash
# Run unit and integration tests
cargo test --workspace

# Run the local multi-Pod shared Shim demo (in-memory mock backend)
cargo run -p containerd-shim-workerd -- demo

# Run against a local unmodified workerd binary
WORKERD_BIN=$(which workerd) cargo run -p containerd-shim-workerd -- demo --real-workerd
```

## Naming and conventions

| Component | Identifier |
| :--- | :--- |
| Repository | `popomore/containerd-shim-workerd` |
| Rust package | `containerd-shim-workerd` |
| Shim binary | `containerd-shim-workerd-v1` |
| containerd runtime type | `io.containerd.workerd.v1` |
| Kubernetes `RuntimeClass` | `workerd` |
| Shared manager daemon | `workerd-manager` (planned Sandbox API split) |

## Verified K3s benchmark

Tested on an Apple Silicon Mac Studio Linux ARM64 VM (`k3s-studio`, K3s `v1.36.5`, `workerd 2026-12-17`):

- **31 Ready Pods** (30 JS + 1 Wasm) served by **1** Shim process (`9.7 MiB` PSS, **+56 KiB/Pod**) and **1** `workerd` process (`131.1 MiB` PSS, **+2.14 MiB/Pod** with all 31 Isolates warm).
- **10 → 30 Pods (+20 Pods)** scaled to `Ready` in **1,937 ms**.
- **`kill -9 workerd`** recovered automatically in under **2 seconds** with zero Pod restarts.

See the full [K3s verification report](docs/k3s-verification.md) for details and known limitations.

## Project guides

[Architecture](docs/architecture.md) · [K3s verification report](docs/k3s-verification.md) · [RuntimeClass example](examples/k3s-runtimeclass.yaml) · [K3s test suite](tests/k3s/manifests.yaml)

## License

`containerd-shim-workerd` is licensed under the [Apache License 2.0](LICENSE).
