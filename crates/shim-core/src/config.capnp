using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "dispatcher", worker = .dispatcherWorker),
    (name = "shimInternal", network = (allow = ["127.0.0.1/32"]))
  ],
  sockets = [
    (
      name = "http",
      address = "127.0.0.1:0",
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
    (name = "SHIM_INTERNAL", service = "shimInternal"),
    (name = "SHIM_CONTROL_TOKEN", fromEnvironment = "SHIM_CONTROL_TOKEN"),
    (name = "SHIM_INTERNAL_ADDR", fromEnvironment = "SHIM_INTERNAL_ADDR")
  ]
);
