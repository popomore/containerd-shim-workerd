//! Shared protocol, CRI/OCI, environment, path, and default constants.

/// containerd / Kubernetes CRI runtime identifiers and event topics.
pub mod cri {
    pub const RUNTIME_TYPE: &str = "io.containerd.workerd.v1";
    pub const SHARED_GROUPING_ID: &str = "workerd-shared-pool";

    pub const ANN_CONTAINER_TYPE: &str = "io.kubernetes.cri.container-type";
    pub const ANN_SANDBOX_ID: &str = "io.kubernetes.cri.sandbox-id";
    pub const ANN_SANDBOX_NAMESPACE: &str = "io.kubernetes.cri.sandbox-namespace";
    pub const ANN_SANDBOX_NAME: &str = "io.kubernetes.cri.sandbox-name";
    pub const CONTAINER_TYPE_SANDBOX: &str = "sandbox";

    pub const TOPIC_TASK_CREATE: &str = "/tasks/create";
    pub const TOPIC_TASK_START: &str = "/tasks/start";
    pub const TOPIC_TASK_EXIT: &str = "/tasks/exit";
    pub const TOPIC_TASK_DELETE: &str = "/tasks/delete";
}

/// Environment variable names controlling shim and `workerd` behavior.
pub mod env {
    pub const WORKERD_BIN: &str = "WORKERD_BIN";
    pub const WORKERD_CONFIG: &str = "WORKERD_CONFIG";
    pub const WORKERD_TOKEN: &str = "WORKERD_TOKEN";
    pub const WORKERD_RUNTIME_DIR: &str = "WORKERD_RUNTIME_DIR";
    pub const WORKERD_R2_DIR: &str = "WORKERD_R2_DIR";
    pub const WORKERD_ISOLATE_MEMORY_MB: &str = "WORKERD_ISOLATE_MEMORY_MB";
    pub const WORKERD_POOL_RSS_WARN_MB: &str = "WORKERD_POOL_RSS_WARN_MB";
    pub const WORKERD_POOL_IDLE_RECYCLE_RSS_MB: &str = "WORKERD_POOL_IDLE_RECYCLE_RSS_MB";
    pub const WORKERD_POOL_MEMORY_BUDGET_MB: &str = "WORKERD_POOL_MEMORY_BUDGET_MB";
    pub const SHIM_CONTROL_TOKEN: &str = "SHIM_CONTROL_TOKEN";
    pub const PORT: &str = "PORT";
}

/// Internal Shim ↔ `workerd` HTTP headers and control-plane endpoints.
pub mod protocol {
    pub const HEADER_TASK_ID: &str = "x-workerd-task-id";
    pub const HEADER_TARGET_URL: &str = "x-workerd-target-url";
    pub const HEADER_X_FORWARDED_FOR: &str = "x-forwarded-for";
    pub const HEADER_X_FORWARDED_PROTO: &str = "x-forwarded-proto";

    pub const WORKERD_UDS_BASE_URL: &str = "http://workerd.local";
    pub const PATH_HEALTH: &str = "/_shim/health";
    pub const PATH_WORKERS_PREFIX: &str = "/_shim/workers";
    pub const ROUTE_BUNDLE: &str = "/_shim/bundle/{task_id}";
}

/// Default filesystem paths, socket filenames, and runtime limits.
pub mod defaults {
    pub const WORKERD_BIN: &str = "/usr/local/bin/workerd";
    pub const RUNTIME_DIR: &str = "/run/containerd-shim-workerd";
    pub const R2_DIR: &str = "/var/lib/containerd-shim-workerd";

    pub const WORKERD_SOCKET_NAME: &str = "workerd.sock";
    pub const OUTBOUND_SOCKET_NAME: &str = "outbound.sock";
    pub const CONFIG_CAPNP_NAME: &str = "config.capnp";
    pub const DISPATCHER_JS_NAME: &str = "dispatcher.js";
    pub const ASSETS_DIR_NAME: &str = "assets";
    pub const R2_MOUNTS_DIR_NAME: &str = "r2-mounts";
    pub const R2_SUBDIR_NAME: &str = "r2";
    pub const DO_STORAGE_SUBDIR_NAME: &str = "do-storage";

    pub const OCI_APP_DIR: &str = "app";
    pub const OCI_ROOTFS_DIR: &str = "rootfs";
    pub const OCI_CONFIG_FILE: &str = "config.json";
    pub const OCI_RESOLV_CONF_PATH: &str = "/etc/resolv.conf";
    pub const OCI_HOSTS_PATH: &str = "/etc/hosts";

    pub const WRANGLER_JSON: &str = "wrangler.json";
    pub const WRANGLER_JSONC: &str = "wrangler.jsonc";
    pub const ASSETS_BINDING: &str = "ASSETS";
    pub const COMPATIBILITY_DATE: &str = "2026-01-01";
    pub const CONTAINER_PORT: u16 = 8080;
    pub const TASK_MEMORY_LIMIT_MB: u64 = 32;
    pub const ISOLATE_MEMORY_MB: u64 = 128;
    pub const POOL_RSS_WARN_MB: u64 = 768;
    pub const POOL_MEMORY_SAMPLE_SECS: u64 = 30;
    pub const POOL_MEMORY_BUDGET_MB: u64 = 4096;
}
