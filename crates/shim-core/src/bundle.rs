use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use base64::Engine;
use serde::{Deserialize, Serialize};

use crate::error::{Result, ShimError};

#[derive(Debug, Clone, Deserialize)]
struct OciConfig {
    #[serde(default)]
    process: Option<OciProcess>,
    #[serde(default)]
    root: Option<OciRoot>,
    #[serde(default)]
    mounts: Vec<OciMount>,
    #[serde(default)]
    linux: Option<OciLinux>,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
struct OciMount {
    #[serde(default)]
    destination: String,
    #[serde(default)]
    source: String,
}

#[derive(Debug, Clone, Deserialize)]
struct OciProcess {
    #[serde(default)]
    env: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct OciRoot {
    path: String,
}

#[derive(Debug, Clone, Deserialize)]
struct OciLinux {
    #[serde(default)]
    resources: Option<OciResources>,
    #[serde(default)]
    namespaces: Vec<OciNamespace>,
}

#[derive(Debug, Clone, Deserialize)]
struct OciNamespace {
    #[serde(rename = "type")]
    ns_type: String,
    #[serde(default)]
    path: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct OciResources {
    #[serde(default)]
    memory: Option<OciMemory>,
}

#[derive(Debug, Clone, Deserialize)]
struct OciMemory {
    #[serde(default)]
    limit: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerManifest {
    #[serde(default = "default_main_module")]
    pub main_module: String,
    #[serde(default = "default_compat_date")]
    pub compatibility_date: String,
    #[serde(default)]
    pub compatibility_flags: Vec<String>,
    #[serde(default)]
    pub wasm_modules: BTreeMap<String, String>,
    #[serde(default = "default_memory_limit_mb")]
    pub memory_limit_mb: u64,
    #[serde(default)]
    pub allow_outbound: bool,
}

fn default_main_module() -> String {
    "index.js".to_string()
}

fn default_compat_date() -> String {
    "2026-01-01".to_string()
}

fn default_memory_limit_mb() -> u64 {
    32
}

impl Default for WorkerManifest {
    fn default() -> Self {
        Self {
            main_module: default_main_module(),
            compatibility_date: default_compat_date(),
            compatibility_flags: Vec::new(),
            wasm_modules: BTreeMap::new(),
            memory_limit_mb: default_memory_limit_mb(),
            allow_outbound: false,
        }
    }
}

/// Extracted Worker bundle ready to be registered in `workerd`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerBundleSpec {
    pub main_module: String,
    pub compatibility_date: String,
    pub compatibility_flags: Vec<String>,
    pub modules: BTreeMap<String, String>,
    pub wasm_modules: BTreeMap<String, String>,
    pub env: BTreeMap<String, String>,
    pub memory_limit_mb: u64,
    pub allow_outbound: bool,
    pub container_port: u16,
    pub netns_path: Option<String>,
    pub assets_root: Option<PathBuf>,
    pub r2_mounts: BTreeMap<String, PathBuf>,
    pub resolv_conf_path: Option<PathBuf>,
    pub annotations: BTreeMap<String, String>,
}

/// Quick inspection of OCI `config.json` to detect CRI Pod Sandbox containers
/// and extract the Pod's Network Namespace path without requiring `/app`.
pub fn inspect_oci_container_kind(bundle_dir: impl AsRef<Path>) -> Result<(bool, Option<String>)> {
    let config_path = bundle_dir.as_ref().join("config.json");
    if !config_path.exists() {
        return Err(ShimError::InvalidBundle {
            path: bundle_dir.as_ref().display().to_string(),
            reason: "missing config.json".to_string(),
        });
    }
    let oci: OciConfig = serde_json::from_str(&fs::read_to_string(&config_path)?)?;
    let is_sandbox = oci
        .annotations
        .get("io.kubernetes.cri.container-type")
        .map(|v| v == "sandbox")
        .unwrap_or(false);
    let netns = oci
        .linux
        .as_ref()
        .and_then(|l| {
            l.namespaces
                .iter()
                .find(|n| n.ns_type == "network")
                .and_then(|n| n.path.clone())
        });
    Ok((is_sandbox, netns))
}

/// Loads an OCI bundle directory (`config.json` + `rootfs/app/*`) into a `WorkerBundleSpec`.
pub fn load_oci_bundle(bundle_dir: impl AsRef<Path>) -> Result<WorkerBundleSpec> {
    let bundle_dir = bundle_dir.as_ref();
    let config_path = bundle_dir.join("config.json");
    if !config_path.exists() {
        return Err(ShimError::InvalidBundle {
            path: bundle_dir.display().to_string(),
            reason: "missing config.json".to_string(),
        });
    }

    let config_raw = fs::read_to_string(&config_path)?;
    let oci: OciConfig = serde_json::from_str(&config_raw)?;

    let rootfs_rel = oci
        .root
        .as_ref()
        .map(|r| r.path.as_str())
        .unwrap_or("rootfs");
    let rootfs_dir = bundle_dir.join(rootfs_rel);

    let app_subpath = oci
        .annotations
        .get("workerd.shim/app-dir")
        .map(|s| s.trim_start_matches('/'))
        .filter(|s| !s.is_empty())
        .unwrap_or("app");
    let app_dir = rootfs_dir.join(app_subpath);
    if !app_dir.is_dir() {
        return Err(ShimError::InvalidBundle {
            path: app_dir.display().to_string(),
            reason: format!("missing rootfs/{app_subpath} directory"),
        });
    }

    let manifest_path = app_dir.join("worker.manifest.json");
    let mut manifest: WorkerManifest = if manifest_path.exists() {
        serde_json::from_str(&fs::read_to_string(&manifest_path)?)?
    } else {
        WorkerManifest::default()
    };

    // Allow Pod annotations to override manifest fields so existing artifact images
    // (such as `worker.mjs` under `/opt/workerd-artifact/apps/worker/dist`) work without rebuilds.
    if let Some(main_mod) = oci.annotations.get("workerd.shim/main-module")
        && !main_mod.is_empty()
    {
        manifest.main_module = main_mod.clone();
    }
    if let Some(compat_date) = oci.annotations.get("workerd.shim/compatibility-date")
        && !compat_date.is_empty()
    {
        manifest.compatibility_date = compat_date.clone();
    }
    if let Some(flags) = oci.annotations.get("workerd.shim/compatibility-flags") {
        manifest.compatibility_flags = flags
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
    }
    if let Some(allow_out) = oci.annotations.get("workerd.shim/allow-outbound") {
        manifest.allow_outbound = allow_out.eq_ignore_ascii_case("true");
    }

    let assets_root = oci
        .annotations
        .get("workerd.shim/assets-dir")
        .map(|s| s.trim_start_matches('/'))
        .filter(|s| !s.is_empty())
        .map(|rel| rootfs_dir.join(rel))
        .filter(|p| p.is_dir());

    let mut modules = BTreeMap::new();
    let mut wasm_modules = BTreeMap::new();
    collect_app_files(
        &app_dir,
        &app_dir,
        assets_root.as_deref(),
        &mut modules,
        &mut wasm_modules,
    )?;

    if !modules.contains_key(&manifest.main_module) {
        return Err(ShimError::InvalidBundle {
            path: app_dir.display().to_string(),
            reason: format!(
                "mainModule '{}' not found under /{}",
                manifest.main_module, app_subpath
            ),
        });
    }

    // Parse OCI process.env ("KEY=VALUE") for ConfigMap/Secret env injection
    let mut env = BTreeMap::new();
    if let Some(proc_cfg) = &oci.process {
        for entry in &proc_cfg.env {
            if let Some((k, v)) = entry.split_once('=') {
                env.insert(k.to_string(), v.to_string());
            }
        }
    }

    // Prefer OCI cgroup memory limit when explicitly set
    let memory_limit_mb = oci
        .linux
        .as_ref()
        .and_then(|l| l.resources.as_ref())
        .and_then(|r| r.memory.as_ref())
        .and_then(|m| m.limit)
        .map(|bytes| (bytes / (1024 * 1024)).max(1))
        .unwrap_or(manifest.memory_limit_mb);

    let container_port = oci
        .annotations
        .get("workerd.shim/port")
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(8080);

    let netns_path = oci.linux.as_ref().and_then(|l| {
        l.namespaces
            .iter()
            .find(|n| n.ns_type == "network")
            .and_then(|n| n.path.clone())
    });

    // Resolve `workerd.shim/r2-bindings: "BLOBS=/data/r2,CACHE=/data/cache"` against OCI mounts
    let mut r2_mounts = BTreeMap::new();
    if let Some(raw_bindings) = oci.annotations.get("workerd.shim/r2-bindings") {
        for pair in raw_bindings.split(',') {
            if let Some((binding, dest)) = pair.trim().split_once('=') {
                let binding = binding.trim();
                let dest = dest.trim();
                if binding.is_empty() || dest.is_empty() {
                    continue;
                }
                if let Some(m) = oci.mounts.iter().find(|m| m.destination == dest && !m.source.is_empty()) {
                    r2_mounts.insert(binding.to_string(), PathBuf::from(&m.source));
                } else {
                    // Fallback to path inside rootfs when not backed by an external OCI mount
                    let rel = dest.trim_start_matches('/');
                    r2_mounts.insert(binding.to_string(), rootfs_dir.join(rel));
                }
            }
        }
    }

    let resolv_conf_path = oci
        .mounts
        .iter()
        .find(|m| m.destination == "/etc/resolv.conf" && !m.source.is_empty())
        .map(|m| PathBuf::from(&m.source));

    Ok(WorkerBundleSpec {
        main_module: manifest.main_module,
        compatibility_date: manifest.compatibility_date,
        compatibility_flags: manifest.compatibility_flags,
        modules,
        wasm_modules,
        env,
        memory_limit_mb,
        allow_outbound: manifest.allow_outbound,
        container_port,
        netns_path,
        assets_root,
        r2_mounts,
        resolv_conf_path,
        annotations: oci.annotations,
    })
}

fn collect_app_files(
    base: &Path,
    current: &Path,
    skip_dir: Option<&Path>,
    modules: &mut BTreeMap<String, String>,
    wasm_modules: &mut BTreeMap<String, String>,
) -> Result<()> {
    if let Some(skip) = skip_dir
        && current == skip
    {
        return Ok(());
    }
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path: PathBuf = entry.path();
        if path.is_dir() {
            collect_app_files(base, &path, skip_dir, modules, wasm_modules)?;
            continue;
        }
        let rel = path
            .strip_prefix(base)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");

        if rel == "worker.manifest.json" {
            continue;
        }

        match path.extension().and_then(|e| e.to_str()) {
            Some("js" | "mjs" | "cjs") => {
                modules.insert(rel, fs::read_to_string(&path)?);
            }
            Some("wasm") => {
                let bytes = fs::read(&path)?;
                let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                wasm_modules.insert(rel, b64);
            }
            _ => {}
        }
    }
    Ok(())
}
