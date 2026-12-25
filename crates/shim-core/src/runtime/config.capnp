using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "dispatcher", worker = .dispatcherWorker),
    (name = "assets", assets = (path = "assets", config = "{\"html_handling\":\"none\"}", userWorker = "dispatcher")),
    (name = "r2", worker = .r2Worker),
    (name = "r2Bucket", bucket = (path = "r2", localDisk = "r2Disk")),
    (name = "r2Disk", disk = (path = "r2-mounts", writable = true)),
    (name = "doDisk", disk = (path = "r2-mounts/do-storage", writable = true)),
    (name = "shimOutbound", external = (address = "unix:outbound.sock", http = ()))
  ],
  sockets = [
    (
      name = "http",
      address = "unix:workerd.sock",
      http = (),
      service = "dispatcher"
    )
  ]
);

const dispatcherWorker :Workerd.Worker = (
  modules = [
    (name = "dispatcher.js", esModule = embed "dispatcher.js")
  ],
  compatibilityDate = "2026-01-01",
  bindings = [
    (name = "LOADER", workerLoader = ()),
    (name = "NATIVE_ASSETS", service = (name = "assets", entrypoint = "AssetWorker")),
    (name = "NATIVE_R2", r2Bucket = (name = "r2", props = (json = "{\"bucket\":\"default\"}"))),
    (name = "SUPERVISOR", durableObjectNamespace = (className = "PodDurableObjectSupervisor")),
    (name = "SHIM_OUTBOUND", service = "shimOutbound"),
    (name = "SHIM_CONTROL_TOKEN", fromEnvironment = "SHIM_CONTROL_TOKEN")
  ],
  durableObjectNamespaces = [
    (className = "PodDurableObjectSupervisor", uniqueKey = "containerd-shim-workerd-supervisor", enableSql = true)
  ],
  durableObjectStorage = (localDisk = "doDisk")
);

const r2Worker :Workerd.Worker = (
  compatibilityDate = "2026-01-01",
  modules = [
    (name = "r2.js", bundled = "/workerd/r2.js")
  ],
  bindings = [
    (name = "BLOBS", service = "r2Bucket")
  ]
);
