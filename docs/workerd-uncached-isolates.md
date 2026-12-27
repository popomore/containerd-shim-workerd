# Opt-in uncached stateless dispatch

For low-traffic stateless Pods where retaining compiled isolates is more
expensive than cold starts, set the OCI container annotation
`io.containerd.workerd.isolate-cache=off`. Kubernetes users must configure
the containerd CRI runtime to forward this annotation into the OCI spec
(e.g. through the runtime's `pod_annotations` allowlist), then recreate the
Pod. Confirm the generated OCI annotation before testing.

The dispatcher uses `WorkerLoader.load()` for each invocation rather than a
named `get()` cache entry. This avoids adding retained named cache identities
for those invocations, but does not immediately free RSS: V8 garbage collection,
in-flight requests, WebSockets and native allocator behavior determine actual
reclamation. It increases cold-start latency, CPU and bundle reads, especially
for Wasm. Keep the default named cache for frequently invoked workers. Durable
Object bindings always use named caching, even with the annotation. Normal
assets-first handling, scoped R2, outbound and tail bindings are retained.
The setting only affects newly loaded workers, not previously retained named
isolates. Benchmark idle and peak PSS on the pinned workerd version before
enabling it broadly.
