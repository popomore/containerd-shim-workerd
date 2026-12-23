using Workerd = import "/workerd/workerd.capnp";

# Vanilla workerd configuration (launched with `workerd serve --experimental config.capnp`).
# Exposes a single Host Dispatcher Worker with the `workerLoader` binding so
# `containerd-shim-workerd-v1` can dynamically load and route multiple Pods in a shared Isolate pool.
const config :Workerd.Config = (
  services = [
    (name = "dispatcher", worker = .dispatcherWorker)
  ],
  sockets = [
    (
      name = "http",
      address = "127.0.0.1:18787",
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
    (name = "SHIM_CONTROL_TOKEN", text = "dev-shim-token")
  ]
);
