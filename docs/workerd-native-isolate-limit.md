# Native isolate memory limit

For the embedded configuration, the shim now renders the existing
`WORKERD_ISOLATE_MEMORY_MB` setting into WorkerLoader's native
`limits = (memoryMb = ...)` before every workerd spawn, including supervisor
restarts. Previously the variable was exported to the child process but the
embedded loader binding did not consume it.

- Default: 128 MiB for each dynamic isolate, not a per-Pod or shared-pool
  RSS limit.
- Values 1–3584 MiB select a native limit. 0 requests the workerd/V8 default
  (no shim-configured native limit); values above 3584 are rejected before
  spawning the embedded runtime.
- This requires a workerd version with WorkerLoader limits support, verified
  in the v1.20261217.1 schema. Older versions lacking that field cannot
  start the rendered config. Upgrade workerd before deploying the shim.
- Custom `WORKERD_CONFIG` files are not rewritten; configure the loader's
  limits explicitly there. The environment variable is still exported for
  compatibility but does not enforce a custom config's limit.
- V8 can temporarily exceed this limit; heap and external memory (including
  Wasm) are considered by the native runtime. It is neither a cgroup
  limit nor an immediate RSS reclamation mechanism. A worker exceeding
  the limit may fail requests or be unloaded; its next request can cold
  start. Validate applications that use large heaps/Wasm before rollout.

Before deploying, test the pinned workerd's generated configuration with a
representative workload. Compare PSS, peak memory, request errors and cold
starts at the current setting. Increase the setting for legitimately large
isolates if necessary instead of lowering the pool limit blindly.

Upstream schema:
https://github.com/cloudflare/workerd/blob/v1.20261217.1/src/workerd/server/workerd.capnp
