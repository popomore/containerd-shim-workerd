# Shared Workerd pool memory

The per-isolate limit and the pool's admission budget are not limits on the
actual resident memory of the shared Workerd process. Named dynamic workers
created with WorkerLoader.get() can remain cached after the dispatcher removes
a task route. Repeated task generations can therefore accumulate memory.

On Linux the supervisor samples the **child Workerd PID**, not the shim or
cgroup, approximately every 30 seconds. It reads Rss and Pss from
`/proc/<pid>/smaps_rollup`, falling back to VmRSS from
`/proc/<pid>/status` when necessary. PSS apportions shared pages; RSS includes
all resident shared pages, so it must not be summed across processes as
physical memory. The logs report KiB, and environment thresholds use MiB.

| Environment variable | Default | Behavior |
| --- | ---: | --- |
| `WORKERD_POOL_RSS_WARN_MB` | 768 | Warn once per threshold-crossing per PID; 0 disables warnings. |
| `WORKERD_POOL_IDLE_RECYCLE_RSS_MB` | 0 | Opt-in idle pool recycling at this RSS threshold; 0 disables recycling. |

## Idle-only recycling

The embedded dispatcher is eligible only when two consecutive samples for the
same PID cross the threshold and both the shim's conservative registration
tracker and the authenticated dispatcher registry confirm no Worker routes.
An uncertain or failed registration prevents recycling until a successful
eviction or process restart. Custom configurations are excluded because their
services might not be represented in the registry.

The supervisor rechecks ownership and PID before sending SIGTERM to the current
child. New registrations are rejected during the planned drain and can be
retried by the caller. Replacement is started only after the previous child
exits, preserving exclusive ownership of persistent R2 and Durable Object
storage. The process is not forcibly killed if drain stalls; the supervisor
logs the delay. A newly spawned child that fails readiness can be terminated
and retried. Unplanned exits retain the existing crash recovery policy.

**This is not an active-pool memory limit or a guarantee of memory reclamation.**
A pool with even one registered Worker remains running regardless of RSS.
This initial implementation deliberately avoids terminating active workers,
migrating connections, or running two Workerd processes against one storage
directory. Enable idle recycling only after validating that the workload can
retry task starts during a drain. Monitor RSS/PSS and regression-test
persistence and graceful shutdown on Linux before rollout.
