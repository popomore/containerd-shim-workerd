<div align="center">
  <h1>containerd-shim-workerd</h1>
  <p>
    <a href="https://github.com/popomore/containerd-shim-workerd/actions/workflows/ci.yml"><img src="https://github.com/popomore/containerd-shim-workerd/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
    <a href="https://github.com/popomore/containerd-shim-workerd/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License"></a>
  </p>
</div>

`containerd-shim-workerd` is a `containerd` Runtime v2 shim written in Rust for running JavaScript/TypeScript and WebAssembly workloads managed by `containerd` (directly or via Kubelet CRI) as isolated V8 Isolates inside shared, unmodified [`workerd`](https://github.com/cloudflare/workerd) processes.

It is designed to coexist alongside `runc` and `crun` in standard K3s and Kubernetes clusters without replacing `containerd` or implementing a custom CRI.

## Documentation

- [Architecture Design](docs/architecture.md) — Shared Shim design, Pod CNI NetNS proxying, OCI artifact conventions, and crash recovery.
- [Building OCI App Images](docs/building-images.md) — Packaging JS/TS ES Modules and Rust/Wasm apps as `FROM scratch` OCI images.
- [K3s Verification Report](docs/k3s-verification.md) — End-to-end K3s functional verification and 31-Pod density benchmarks on ARM64 Linux.

## Quick Start

### Prerequisites

- Linux (`aarch64` or `x86_64`) with `containerd` v2.x (verified on K3s `v1.36.5+k3s1` / containerd `v2.3.4`)
- Unmodified [`workerd`](https://github.com/cloudflare/workerd) binary installed at `/usr/local/bin/workerd`
- Rust toolchain (for building from source)

### Installation

```bash
cargo build --release -p containerd-shim-workerd
sudo install -m 0755 target/release/containerd-shim-workerd-v1 /usr/local/bin/containerd-shim-workerd-v1
```

The internal `workerd` Host Dispatcher and `config.capnp` (with a fresh per-boot random control token) are embedded in `containerd-shim-workerd-v1` and materialized automatically under `/run/containerd-shim-workerd/` at startup—no external `config.capnp` or `dispatcher.js` files are required.

Register the runtime handler in containerd (K3s drop-in at `/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/workerd.toml`):

```toml
[plugins."io.containerd.cri.v1.runtime".containerd.runtimes.workerd]
  runtime_type = "io.containerd.workerd.v1"
  runtime_path = "/usr/local/bin/containerd-shim-workerd-v1"
```

Restart K3s to load the runtime handler:

```bash
sudo systemctl restart k3s
```

### Building an App Image

Package your ES Module (`index.js`), optional `.wasm` files, and optional `wrangler.json` / `wrangler.jsonc` under `/app` in a minimal `FROM scratch` image:

```dockerfile
FROM scratch
COPY app /app
ENTRYPOINT ["/app/index.js"]
```

```bash
# Build and push to a registry
docker build --platform linux/arm64 -t registry.example.com/hello:v1 .
docker push registry.example.com/hello:v1

# Or import directly into K3s without a registry
docker save registry.example.com/hello:v1 -o hello.tar
sudo k3s ctr -n k8s.io images import hello.tar
```

See [Building OCI App Images](docs/building-images.md) for TypeScript bundling, Rust/Wasm modules, and `wrangler.json` / `wrangler.jsonc` options.

### Running an Example

```bash
# Apply the RuntimeClass and sample Deployment
kubectl apply -f examples/k3s-runtimeclass.yaml
```

For full end-to-end K3s manifests (JS + Wasm images, `ConfigMap`, `Secret`, `Service`, probes, and `runc` coexistence), see [tests/k3s/](tests/k3s/manifests.yaml).

### Running Tests

```bash
cargo test --workspace
```

## Benchmarks

Verified on K3s `v1.36.5+k3s1` (Ubuntu Noble ARM64 VM on Mac Studio) with `workerd 2026-12-17`:

| Metric | Result |
| :--- | :--- |
| Ready Pods per Shim / `workerd` process | 31 Pods → **1** Shim + **1** `workerd` |
| Marginal Shim memory (PSS) | **+56 KiB / Pod** (`9.7 MiB` total at 31 Pods) |
| Marginal `workerd` memory (PSS, warm Isolates) | **+2.14 MiB / Pod** (`131.1 MiB` total at 31 Pods) |
| Scale-up latency (`10 → 30` Pods to `Ready`) | **1,937 ms** |
| Crash recovery (`kill -9 workerd`) | **< 2 s** automatic restart & resync, zero Pod restarts |

## Limitations

`containerd-shim-workerd` targets high-density serverless HTTP and Wasm workloads rather than full OCI container compatibility:

- **Not a general-purpose OCI runtime.** Images must package JS/TS ES Modules or Wasm modules under `/app` with an `ENTRYPOINT` or Pod `command`. Arbitrary Linux ELF binaries, native Node.js addons, shell commands, child processes, raw syscalls, `kubectl exec`, `Exec` probes, and privileged containers are not supported.
- **Shared-process networking.** Inbound HTTP and WebSockets keep native Pod IPs, `ClusterIP` Services, and HTTP probes via per-Pod `setns` listeners forwarded over Unix Domain Sockets; outbound HTTP, HTTPS, and WebSockets (`globalOutbound`) resolve DNS via `hickory-resolver` against each Pod's `/etc/resolv.conf` and `/etc/hosts` and dial inside the Pod's CNI Network Namespace (preserving Pod source IP and Kubernetes `NetworkPolicy`), while generic raw TCP servers and UDP sockets remain restricted or unsupported.
- **Resource limits and OOM isolation.** V8 Isolate limits and shim admission budgets cannot fully replace per-container Linux cgroups; an extreme OOM in one Isolate can crash its shared `workerd` process (mitigated by automatic recovery and planned multi-pool cgroup sharding).
- **Logical lifecycle and memory reclamation.** `Stop`/`Kill` is logical route eviction, and deleting Pods does not immediately return freed V8/allocator pages to the OS.
- **Stateful and multi-container workloads.** Native `ASSETS` and persistent `R2` bindings (`/var/lib/containerd-shim-workerd`, `WORKERD_R2_DIR`, scoped by `<namespace>/<bucket_name>`) are supported, while arbitrary POSIX filesystem `PVC` mounts, `StatefulSet`, `Sidecar`, `InitContainer`, and multi-container Pods are not yet implemented.

## Project Details

| Component | Identifier |
| :--- | :--- |
| Repository | `popomore/containerd-shim-workerd` |
| Rust package | `containerd-shim-workerd` |
| Shim binary | `containerd-shim-workerd-v1` |
| containerd runtime type | `io.containerd.workerd.v1` |
| Kubernetes `RuntimeClass` | `workerd` |
| Shared manager daemon | `workerd-manager` (planned Sandbox API split) |

`containerd-shim-workerd` is licensed under the [MIT License](LICENSE).
