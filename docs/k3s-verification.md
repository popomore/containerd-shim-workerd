# K3s Verification Report

> **Environment**: Ubuntu Noble ARM64 VM on Mac Studio (`k3s-studio`)  
> **Stack**: K3s `v1.36.5+k3s1` · containerd `v2.3.4-k3s1.36` · vanilla `workerd 2026-12-17` (`v8 16.0.141.12`) · `containerd-shim-workerd-v1`

## 1. Density & Memory Benchmark (4 → 31 Pods)

| Stage | Ready Workerd Pods | Shim Processes | `workerd` Processes | Shim PSS / RSS | `workerd` PSS / RSS | Marginal PSS / Pod | Scale-Up Elapsed |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Baseline (3 JS + 1 Wasm) | 4 | **1** | **1** | 8.2 / 9.8 MiB | 73.3 / 74.8 MiB | — | ~3s |
| Scaled to 10 JS + 1 Wasm | 11 | **1** | **1** | 8.4 / 10.0 MiB | 88.8 / 90.3 MiB | Shim +0.02 MiB · workerd +2.21 MiB | **1,656 ms** (+7 Pods) |
| Scaled to 30 JS + 1 Wasm | 31 | **1** | **1** | 9.7 / 11.3 MiB | 131.1 / 132.6 MiB | Shim **+56 KiB** · workerd **+2.14 MiB** | **1,937 ms** (+20 Pods) |
| Scaled back to 3 JS + 1 Wasm | 4 | **1** | **1** | 10.1 / 11.7 MiB | 136.2 / 137.7 MiB | Memory not immediately returned to OS (V8/LRU cache) | — |

## 2. End-to-End Functional Verification Summary

| Category | Capability | Status | Observed Evidence |
| :--- | :--- | :---: | :--- |
| Architecture | K3s `RuntimeClass` + containerd v2 Drop-in | Verified | `config-v3.toml.d` drop-in + `RuntimeClass` active; coexists with `runc` on same node |
| Architecture | Multi-Pod shared Shim & shared `workerd` | Verified | 31 Ready Pods served by **1** Shim process and **1** `workerd` process |
| Images | Minimal `FROM scratch` OCI bundles | Verified | `hello-js:v1` (4.3 KiB), `hello-js:v2` (4.3 KiB), `hello-wasm:v1` (5.8 KiB) |
| Execution | JS ES Modules & Wasm Modules | Verified | `hello-js` JSON responses + `hello-wasm` computed `100 + 234 = 334` |
| Networking | Independent Pod IP, ClusterIP Service, CoreDNS | Verified | Direct `http://<PodIP>:8080` and `http://hello-js` load-balanced across replicas |
| Config | ConfigMap & Secret Injection | Verified | `envFrom` injected `CONFIG_MSG` and `API_SECRET` into Worker `env` binding |
| Workloads | Deployment, ReplicaSet, Rolling Update (`v1 -> v2`) | Verified | Zero-downtime rollout switched live responses from `v1` to `v2` |
| Observability | `kubectl logs` & HTTP Readiness/Liveness Probes | Verified | Per-Pod structured log demultiplexing via CRI stdout FIFO; `/healthz` probes green |
| Observability | `kubectl exec` | Unsupported (expected) | Cleanly returns `/containerd.task.v3.Task/Exec is not supported` |
| Resilience | `workerd` Crash Detection & Automatic Recovery | Verified | `kill -9 <workerd_pid>` recovered in <2s with new PID and zero Pod restarts |

## 3. Known Limitations & Next Steps

1. **Scale-Down Memory Reclamation**: Evicting routes from `workerd` does not immediately return V8 heap/allocator pages to the OS. Multi-pool rotation (`workerd-manager`) is planned to bound RSS over long lifetimes.
2. **Per-Pool cgroups & `Task::stats`**: Adding pool-level cgroup v2 hard limits and CRI `Stats` reporting (`kubectl top` / HPA).
3. **Sandbox API Migration**: Splitting the thin `containerd-shim-workerd-v1` CLI from a persistent `workerd-manager` daemon using containerd 2.0 Sandbox API.
