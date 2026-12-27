use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::Engine;
use oci_spec::runtime::{LinuxNamespaceType, Spec};
use serde::{Deserialize, Serialize};

use crate::consts::{cri, defaults, env as env_keys};
use crate::error::{Result, ShimError};

const WRANGLER_SCHEMA_JSON: &str = include_str!("../../../../schemas/wrangler.schema.json");
const MAX_BUNDLE_BYTES: usize = 64 * 1024 * 1024;

fn wrangler_validator() -> &'static jsonschema::Validator {
    static VALIDATOR: OnceLock<jsonschema::Validator> = OnceLock::new();
    VALIDATOR.get_or_init(|| {
        let schema: serde_json::Value =
            serde_json::from_str(WRANGLER_SCHEMA_JSON).expect("valid embedded wrangler schema");
        jsonschema::validator_for(&schema).expect("compile embedded wrangler schema")
    })
}

/// Subset of the standard Cloudflare `wrangler.json` configuration validated against
/// `schemas/wrangler.schema.json`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct WranglerConfig {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub main: Option<String>,
    #[serde(default)]
    pub compatibility_date: Option<String>,
    #[serde(default)]
    pub compatibility_flags: Vec<String>,
    #[serde(default)]
    pub vars: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub assets: Option<WranglerAssets>,
    #[serde(default)]
    pub r2_buckets: Vec<WranglerR2Bucket>,
    #[serde(default)]
    pub durable_objects: Option<WranglerDurableObjects>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum AssetsRunWorkerFirst {
    Bool(bool),
    Patterns(Vec<String>),
}

impl Default for AssetsRunWorkerFirst {
    fn default() -> Self {
        Self::Bool(true)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerAssets {
    pub directory: String,
    #[serde(default)]
    pub binding: Option<String>,
    #[serde(default)]
    pub run_worker_first: Option<AssetsRunWorkerFirst>,
    #[serde(default)]
    pub not_found_handling: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct WranglerDurableObjects {
    #[serde(default)]
    pub bindings: Vec<WranglerDurableObjectBinding>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerDurableObjectBinding {
    pub name: String,
    pub class_name: String,
}

/// Resolved Durable Object binding with a stable storage scope across Pod restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableObjectBinding {
    pub binding: String,
    pub class_name: String,
    pub scope: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerR2Bucket {
    pub binding: String,
    #[serde(default)]
    pub bucket_name: Option<String>,
}

/// Resolved R2 bucket binding with a stable storage scope across Pod restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct R2BucketBinding {
    pub binding: String,
    pub scope: String,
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
    pub env: BTreeMap<String, serde_json::Value>,
    pub memory_limit_mb: u64,
    pub container_port: u16,
    pub netns_path: Option<String>,
    pub resolv_conf_path: Option<PathBuf>,
    pub hosts_path: Option<PathBuf>,
    pub assets_root: Option<PathBuf>,
    pub assets_binding: Option<String>,
    pub assets_run_worker_first: AssetsRunWorkerFirst,
    pub assets_not_found_handling: Option<String>,
    pub r2_buckets: Vec<R2BucketBinding>,
    pub durable_objects: Vec<DurableObjectBinding>,
    pub annotations: BTreeMap<String, String>,
}

/// Lightweight per-task metadata retained in Rust memory after initial bundle validation.
/// Avoids duplicating JS/Wasm source buffers across Rust and `workerd`.
#[derive(Debug, Clone)]
pub struct TaskBundleMeta {
    pub memory_limit_mb: u64,
    pub container_port: u16,
    pub netns_path: Option<String>,
    pub resolv_conf_path: Option<PathBuf>,
    pub hosts_path: Option<PathBuf>,
    pub assets_root: Option<PathBuf>,
    pub annotations: BTreeMap<String, String>,
}

impl From<&WorkerBundleSpec> for TaskBundleMeta {
    fn from(spec: &WorkerBundleSpec) -> Self {
        Self {
            memory_limit_mb: spec.memory_limit_mb,
            container_port: spec.container_port,
            netns_path: spec.netns_path.clone(),
            resolv_conf_path: spec.resolv_conf_path.clone(),
            hosts_path: spec.hosts_path.clone(),
            assets_root: spec.assets_root.clone(),
            annotations: spec.annotations.clone(),
        }
    }
}

/// Strips JSONC (`//` line comments, `/* ... */` block comments, and trailing commas)
/// outside string literals so both `wrangler.json` and `wrangler.jsonc` parse cleanly.
pub fn strip_jsonc(input: &str) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut no_comments = Vec::with_capacity(len);
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;

    while i < len {
        let b = bytes[i];
        if in_str {
            no_comments.push(b);
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_str = true;
            no_comments.push(b);
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        no_comments.push(b);
        i += 1;
    }

    // Second pass: remove trailing commas before `}` or `]` outside strings.
    let mut out = Vec::with_capacity(no_comments.len());
    let nlen = no_comments.len();
    let mut j = 0;
    in_str = false;
    escaped = false;
    while j < nlen {
        let b = no_comments[j];
        if in_str {
            out.push(b);
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            j += 1;
            continue;
        }
        if b == b'"' {
            in_str = true;
            out.push(b);
            j += 1;
            continue;
        }
        if b == b',' {
            let mut k = j + 1;
            while k < nlen && no_comments[k].is_ascii_whitespace() {
                k += 1;
            }
            if k < nlen && (no_comments[k] == b'}' || no_comments[k] == b']') {
                j += 1;
                continue;
            }
        }
        out.push(b);
        j += 1;
    }

    String::from_utf8_lossy(&out).into_owned()
}

/// Validates and parses a `wrangler.json` / `wrangler.jsonc` document against
/// `schemas/wrangler.schema.json`.
pub fn parse_and_validate_wrangler_json(raw: &str, path: &Path) -> Result<WranglerConfig> {
    let cleaned = strip_jsonc(raw);
    let value: serde_json::Value = serde_json::from_str(&cleaned)?;
    let errors: Vec<String> = wrangler_validator()
        .iter_errors(&value)
        .map(|e| format!("{} ({})", e, e.instance_path()))
        .collect();
    if !errors.is_empty() {
        return Err(ShimError::InvalidBundle {
            path: path.display().to_string(),
            reason: format!(
                "wrangler.json schema validation failed: {}",
                errors.join("; ")
            ),
        });
    }
    Ok(serde_json::from_value(value)?)
}

/// Quick inspection of standard OCI `config.json` to detect CRI Pod Sandbox containers
/// and extract the Pod's CNI Network Namespace path.
pub fn inspect_oci_container_kind(bundle_dir: impl AsRef<Path>) -> Result<(bool, Option<String>)> {
    let config_path = bundle_dir.as_ref().join(defaults::OCI_CONFIG_FILE);
    let spec = Spec::load(&config_path).map_err(|e| ShimError::InvalidBundle {
        path: config_path.display().to_string(),
        reason: e.to_string(),
    })?;

    let is_sandbox = spec
        .annotations()
        .as_ref()
        .and_then(|a| a.get(cri::ANN_CONTAINER_TYPE))
        .map(|v| v == cri::CONTAINER_TYPE_SANDBOX)
        .unwrap_or(false);

    let netns = extract_netns(&spec);
    Ok((is_sandbox, netns))
}

/// Loads a standard OCI bundle (`config.json` + `rootfs/<WORKDIR>`) into a `WorkerBundleSpec`.
///
/// Follows OCI Runtime Spec (`process.cwd`, `process.args`, `process.env`, `linux.resources`,
/// `linux.namespaces`) and Cloudflare `wrangler.json` conventions (validated via JSON Schema).
pub fn load_oci_bundle(bundle_dir: impl AsRef<Path>) -> Result<WorkerBundleSpec> {
    let bundle_dir = bundle_dir.as_ref();
    let config_path = bundle_dir.join(defaults::OCI_CONFIG_FILE);
    let spec = Spec::load(&config_path).map_err(|e| ShimError::InvalidBundle {
        path: config_path.display().to_string(),
        reason: e.to_string(),
    })?;

    let rootfs_rel = spec
        .root()
        .as_ref()
        .map(|r| r.path().as_path())
        .unwrap_or_else(|| Path::new(defaults::OCI_ROOTFS_DIR));
    let rootfs_dir = bundle_dir.join(rootfs_rel);

    // Resolve application directory from standard OCI `process.cwd` (WORKDIR), defaulting to `/app`.
    let cwd_rel = spec
        .process()
        .as_ref()
        .map(|p| {
            p.cwd()
                .to_string_lossy()
                .trim_start_matches('/')
                .to_string()
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| defaults::OCI_APP_DIR.to_string());
    let app_dir = rootfs_dir.join(&cwd_rel);
    if !app_dir.is_dir() {
        return Err(ShimError::InvalidBundle {
            path: app_dir.display().to_string(),
            reason: format!("missing application directory '/{cwd_rel}' in rootfs"),
        });
    }

    // Load and JSON-Schema-validate `wrangler.json` or `wrangler.jsonc` when present.
    let wrangler_path = {
        let json = app_dir.join(defaults::WRANGLER_JSON);
        let jsonc = app_dir.join(defaults::WRANGLER_JSONC);
        if json.is_file() {
            Some(json)
        } else if jsonc.is_file() {
            Some(jsonc)
        } else {
            None
        }
    };
    let wrangler = if let Some(path) = wrangler_path {
        let raw = fs::read_to_string(&path)?;
        parse_and_validate_wrangler_json(&raw, &path)?
    } else {
        WranglerConfig::default()
    };

    let (assets_root, assets_binding, assets_run_worker_first, assets_not_found_handling) =
        match &wrangler.assets {
            Some(a) => {
                let dir = app_dir.join(a.directory.trim_start_matches("./"));
                if !dir.is_dir() {
                    return Err(ShimError::InvalidBundle {
                        path: dir.display().to_string(),
                        reason: format!("assets.directory '{}' not found", a.directory),
                    });
                }
                let run_first = a.run_worker_first.clone().unwrap_or_default();
                let binding = a.binding.clone().or_else(|| {
                    if matches!(run_first, AssetsRunWorkerFirst::Bool(true)) {
                        Some(defaults::ASSETS_BINDING.to_string())
                    } else {
                        None
                    }
                });
                (Some(dir), binding, run_first, a.not_found_handling.clone())
            }
            None => (None, None, AssetsRunWorkerFirst::default(), None),
        };

    let mut modules = BTreeMap::new();
    let mut wasm_modules = BTreeMap::new();
    let mut total_bytes = 0usize;
    collect_app_files(
        &app_dir,
        &app_dir,
        assets_root.as_deref(),
        &mut total_bytes,
        &mut modules,
        &mut wasm_modules,
    )?;

    // Determine main module: `wrangler.json` `main` -> OCI `process.args[0]` -> `index.js` / `worker.mjs`.
    let main_module = wrangler
        .main
        .as_deref()
        .map(|m| m.trim_start_matches("./").to_string())
        .or_else(|| {
            spec.process()
                .as_ref()
                .and_then(|p| p.args().as_ref())
                .and_then(|args| args.first())
                .and_then(|arg| {
                    let trimmed = arg.trim_start_matches('/');
                    trimmed
                        .strip_prefix(&format!("{cwd_rel}/"))
                        .map(String::from)
                        .or_else(|| {
                            Path::new(arg)
                                .file_name()
                                .map(|f| f.to_string_lossy().to_string())
                        })
                })
                .filter(|name| modules.contains_key(name))
        })
        .unwrap_or_else(|| {
            if modules.contains_key("index.js") {
                "index.js".to_string()
            } else {
                "worker.mjs".to_string()
            }
        });

    if !modules.contains_key(&main_module) {
        return Err(ShimError::InvalidBundle {
            path: app_dir.display().to_string(),
            reason: format!("entry module '{main_module}' not found under '/{cwd_rel}'"),
        });
    }

    // Merge `wrangler.json` `vars` with OCI `process.env` (Kubernetes ConfigMap/Secret env wins).
    let mut env = wrangler.vars;
    if let Some(proc_cfg) = spec.process()
        && let Some(env_list) = proc_cfg.env()
    {
        for entry in env_list {
            if let Some((k, v)) = entry.split_once('=') {
                env.insert(k.to_string(), serde_json::Value::String(v.to_string()));
            }
        }
    }

    // Standard `PORT` env var (defaults to 8080).
    let container_port = env
        .get(env_keys::PORT)
        .and_then(|p| p.as_str())
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(defaults::CONTAINER_PORT);

    // Use OCI cgroup memory limit (from Kubernetes `resources.limits.memory`), defaulting to 32 MiB when unset.
    let memory_limit_mb = spec
        .linux()
        .as_ref()
        .and_then(|l| l.resources().as_ref())
        .and_then(|r| r.memory().as_ref())
        .and_then(|m| m.limit())
        .filter(|&bytes| bytes > 0)
        .map(|bytes| ((bytes as u64) / (1024 * 1024)).max(1))
        .unwrap_or(defaults::TASK_MEMORY_LIMIT_MB);

    let annotations: BTreeMap<String, String> = spec
        .annotations()
        .as_ref()
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();

    let k8s_ns = annotations
        .get(cri::ANN_SANDBOX_NAMESPACE)
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let k8s_pod = annotations
        .get(cri::ANN_SANDBOX_NAME)
        .map(String::as_str)
        .filter(|s| !s.is_empty());

    let r2_buckets = wrangler
        .r2_buckets
        .into_iter()
        .map(|b| {
            let bucket_id = b
                .bucket_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| wrangler.name.clone())
                .or_else(|| k8s_pod.map(str::to_string))
                .unwrap_or_else(|| b.binding.clone());
            let scope = match k8s_ns {
                Some(ns) => format!("{ns}/{bucket_id}"),
                None => format!("local/{bucket_id}"),
            };
            R2BucketBinding {
                binding: b.binding,
                scope,
            }
        })
        .collect();

    let app_scope_name = wrangler
        .name
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(k8s_pod)
        .unwrap_or("default");
    let durable_objects = wrangler
        .durable_objects
        .map(|d| d.bindings)
        .unwrap_or_default()
        .into_iter()
        .map(|b| {
            let ns_prefix = k8s_ns.unwrap_or("local");
            DurableObjectBinding {
                binding: b.name,
                scope: format!("{ns_prefix}/{app_scope_name}/{}", b.class_name),
                class_name: b.class_name,
            }
        })
        .collect();

    Ok(WorkerBundleSpec {
        main_module,
        compatibility_date: wrangler
            .compatibility_date
            .unwrap_or_else(|| defaults::COMPATIBILITY_DATE.to_string()),
        compatibility_flags: wrangler.compatibility_flags,
        modules,
        wasm_modules,
        env,
        memory_limit_mb,
        container_port,
        netns_path: extract_netns(&spec),
        resolv_conf_path: extract_mount_source(&spec, defaults::OCI_RESOLV_CONF_PATH),
        hosts_path: extract_mount_source(&spec, defaults::OCI_HOSTS_PATH),
        assets_root,
        assets_binding,
        assets_run_worker_first,
        assets_not_found_handling,
        r2_buckets,
        durable_objects,
        annotations,
    })
}

fn extract_netns(spec: &Spec) -> Option<String> {
    spec.linux()
        .as_ref()
        .and_then(|l| l.namespaces().as_ref())
        .and_then(|ns_list| {
            ns_list
                .iter()
                .find(|n| n.typ() == LinuxNamespaceType::Network)
                .and_then(|n| n.path().as_ref())
                .map(|p| p.to_string_lossy().to_string())
        })
}

fn extract_mount_source(spec: &Spec, destination: &str) -> Option<PathBuf> {
    let dst = Path::new(destination);
    spec.mounts().as_ref().and_then(|mounts| {
        mounts
            .iter()
            .find(|m| m.destination() == dst)
            .and_then(|m| m.source().clone())
    })
}

fn collect_app_files(
    base: &Path,
    current: &Path,
    skip_dir: Option<&Path>,
    total_bytes: &mut usize,
    modules: &mut BTreeMap<String, String>,
    wasm_modules: &mut BTreeMap<String, String>,
) -> Result<()> {
    if let Some(skip) = skip_dir
        && current == skip
    {
        return Ok(());
    }
    if let Some(name) = current.file_name().and_then(|n| n.to_str())
        && matches!(name, "node_modules" | ".git")
    {
        return Ok(());
    }
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path: PathBuf = entry.path();
        if path.is_dir() {
            collect_app_files(base, &path, skip_dir, total_bytes, modules, wasm_modules)?;
            continue;
        }
        let rel = path
            .strip_prefix(base)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");

        match path.extension().and_then(|e| e.to_str()) {
            Some("js" | "mjs" | "cjs") => {
                let src = fs::read_to_string(&path)?;
                *total_bytes += src.len();
                if *total_bytes > MAX_BUNDLE_BYTES {
                    return Err(ShimError::InvalidBundle {
                        path: base.display().to_string(),
                        reason: format!(
                            "worker bundle exceeds maximum size of {} MiB",
                            MAX_BUNDLE_BYTES / (1024 * 1024)
                        ),
                    });
                }
                modules.insert(rel, src);
            }
            Some("wasm") => {
                let bytes = fs::read(&path)?;
                *total_bytes += bytes.len();
                if *total_bytes > MAX_BUNDLE_BYTES {
                    return Err(ShimError::InvalidBundle {
                        path: base.display().to_string(),
                        reason: format!(
                            "worker bundle exceeds maximum size of {} MiB",
                            MAX_BUNDLE_BYTES / (1024 * 1024)
                        ),
                    });
                }
                let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                wasm_modules.insert(rel, b64);
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "workerd-bundle-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_oci_config(dir: &Path, extra_json: serde_json::Value) {
        let mut base = serde_json::json!({
            "ociVersion": "1.0.2",
            "process": {
                "user": { "uid": 0, "gid": 0 },
                "args": ["/app/index.js"],
                "env": ["PORT=9090", "OVERRIDE_VAR=from-k8s"],
                "cwd": "/app"
            },
            "root": { "path": "rootfs" },
            "linux": {
                "resources": { "memory": { "limit": 67108864 } },
                "namespaces": [
                    { "type": "network", "path": "/var/run/netns/cni-test" }
                ]
            },
            "mounts": [
                { "destination": "/etc/resolv.conf", "source": "/tmp/pod-resolv.conf" },
                { "destination": "/etc/hosts", "source": "/tmp/pod-hosts" }
            ],
            "annotations": {
                "io.kubernetes.cri.sandbox-namespace": "prod-ns",
                "io.kubernetes.cri.sandbox-name": "my-pod"
            }
        });
        if let (Some(base_obj), Some(extra_obj)) = (base.as_object_mut(), extra_json.as_object()) {
            for (k, v) in extra_obj {
                base_obj.insert(k.clone(), v.clone());
            }
        }
        fs::write(
            dir.join("config.json"),
            serde_json::to_string_pretty(&base).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn strip_jsonc_preserves_strings_and_strips_comments_and_trailing_commas() {
        let raw = r#"{
            // line comment
            "url": "https://example.com//not-a-comment",
            "block": "/* also kept */ \"escaped\"",
            /* block
               comment */
            "arr": [1, 2, ],
        }"#;
        let cleaned = strip_jsonc(raw);
        let parsed: serde_json::Value = serde_json::from_str(&cleaned).unwrap();
        assert_eq!(parsed["url"], "https://example.com//not-a-comment");
        assert_eq!(parsed["block"], "/* also kept */ \"escaped\"");
        assert_eq!(parsed["arr"], serde_json::json!([1, 2]));
    }

    #[test]
    fn inspect_oci_container_kind_distinguishes_sandbox_and_app() {
        let dir = temp_dir("kind");
        write_oci_config(
            &dir,
            serde_json::json!({
                "annotations": { "io.kubernetes.cri.container-type": "sandbox" }
            }),
        );
        let (is_sb, netns) = inspect_oci_container_kind(&dir).unwrap();
        assert!(is_sb);
        assert_eq!(netns.as_deref(), Some("/var/run/netns/cni-test"));

        write_oci_config(&dir, serde_json::json!({ "annotations": {} }));
        let (is_sb, _) = inspect_oci_container_kind(&dir).unwrap();
        assert!(!is_sb);

        assert!(inspect_oci_container_kind(dir.join("nonexistent")).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_oci_bundle_handles_wrangler_jsonc_assets_r2_wasm_and_skips_node_modules() {
        let dir = temp_dir("full");
        let app = dir.join("rootfs/app");
        fs::create_dir_all(app.join("static")).unwrap();
        fs::create_dir_all(app.join("node_modules/pkg")).unwrap();
        fs::create_dir_all(app.join(".git")).unwrap();

        fs::write(app.join("worker.mjs"), "export default { fetch() {} };").unwrap();
        fs::write(app.join("add.wasm"), [0x00, 0x61, 0x73, 0x6d]).unwrap();
        fs::write(app.join("static/index.html"), "<h1>hi</h1>").unwrap();
        fs::write(app.join("node_modules/pkg/index.js"), "ignored").unwrap();
        fs::write(app.join(".git/hook.js"), "ignored").unwrap();
        fs::write(
            app.join("wrangler.jsonc"),
            r#"{
                // jsonc config
                "name": "demo",
                "main": "worker.mjs",
                "compatibility_date": "2026-05-01",
                "vars": { "OVERRIDE_VAR": "from-wrangler", "FLAG": true, },
                "assets": { "directory": "static" },
                "r2_buckets": [
                    { "binding": "BLOBS", "bucket_name": "demo-blobs" },
                    { "binding": "FALLBACK_R2" },
                ],
            }"#,
        )
        .unwrap();
        write_oci_config(&dir, serde_json::json!({}));

        let spec = load_oci_bundle(&dir).unwrap();
        assert_eq!(spec.main_module, "worker.mjs");
        assert_eq!(spec.compatibility_date, "2026-05-01");
        assert_eq!(spec.container_port, 9090);
        assert_eq!(spec.memory_limit_mb, 64);
        assert_eq!(spec.env["OVERRIDE_VAR"], serde_json::json!("from-k8s"));
        assert_eq!(spec.env["FLAG"], serde_json::json!(true));
        assert_eq!(spec.assets_binding.as_deref(), Some("ASSETS"));
        assert!(spec.assets_root.is_some());
        assert_eq!(spec.wasm_modules.len(), 1);
        assert!(spec.modules.contains_key("worker.mjs"));
        assert!(!spec.modules.contains_key("node_modules/pkg/index.js"));
        assert!(!spec.modules.contains_key(".git/hook.js"));
        assert_eq!(
            spec.r2_buckets,
            vec![
                R2BucketBinding {
                    binding: "BLOBS".to_string(),
                    scope: "prod-ns/demo-blobs".to_string(),
                },
                R2BucketBinding {
                    binding: "FALLBACK_R2".to_string(),
                    scope: "prod-ns/demo".to_string(),
                },
            ]
        );
        assert_eq!(
            spec.resolv_conf_path.as_deref(),
            Some(Path::new("/tmp/pod-resolv.conf"))
        );
        assert_eq!(
            spec.hosts_path.as_deref(),
            Some(Path::new("/tmp/pod-hosts"))
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn uncached_isolates_require_explicit_annotation_and_no_durable_objects() {
        use crate::runtime::workerd::WorkerRegistration;
        let dir = temp_dir("uncached");
        let app = dir.join("rootfs/app");
        fs::create_dir_all(&app).unwrap();
        fs::write(app.join("index.js"), "export default {};").unwrap();
        write_oci_config(&dir, serde_json::json!({}));
        let mut spec = load_oci_bundle(&dir).unwrap();
        let default_registration = WorkerRegistration::from_spec(&spec, 1);
        assert!(!default_registration.uncached_isolate);
        assert!(
            serde_json::to_value(default_registration)
                .unwrap()
                .get("uncachedIsolate")
                .is_none()
        );
        spec.annotations
            .insert("io.containerd.workerd.isolate-cache".into(), "off".into());
        assert!(WorkerRegistration::from_spec(&spec, 1).uncached_isolate);
        spec.durable_objects.push(DurableObjectBinding {
            binding: "STATE".into(),
            class_name: "State".into(),
            scope: "test/state".into(),
        });
        assert!(!WorkerRegistration::from_spec(&spec, 1).uncached_isolate);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn load_oci_bundle_works_without_wrangler_and_reports_invalid_bundles() {
        let dir = temp_dir("no-wrangler");
        let app = dir.join("rootfs/app");
        fs::create_dir_all(&app).unwrap();
        fs::write(app.join("custom.mjs"), "export default {};").unwrap();
        write_oci_config(
            &dir,
            serde_json::json!({
                "process": {
                    "user": { "uid": 0, "gid": 0 },
                    "args": ["/app/custom.mjs"],
                    "env": [],
                    "cwd": "/app"
                },
                "annotations": {}
            }),
        );

        let spec = load_oci_bundle(&dir).unwrap();
        assert_eq!(spec.main_module, "custom.mjs");
        assert_eq!(spec.container_port, 8080);

        // Missing assets.directory must fail
        fs::write(
            app.join("wrangler.json"),
            r#"{"assets": {"directory": "missing-dir"}}"#,
        )
        .unwrap();
        assert!(matches!(
            load_oci_bundle(&dir),
            Err(ShimError::InvalidBundle { .. })
        ));

        // Missing entry module must fail
        fs::write(app.join("wrangler.json"), r#"{"main": "nope.js"}"#).unwrap();
        assert!(matches!(
            load_oci_bundle(&dir),
            Err(ShimError::InvalidBundle { .. })
        ));

        // Missing app directory must fail
        fs::remove_dir_all(&app).unwrap();
        assert!(matches!(
            load_oci_bundle(&dir),
            Err(ShimError::InvalidBundle { .. })
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_oci_bundle_parses_durable_objects_and_assets_routing() {
        let dir = temp_dir("do-and-assets");
        let app = dir.join("rootfs/app");
        fs::create_dir_all(app.join("public")).unwrap();
        fs::write(app.join("index.js"), "export default { fetch() {} };").unwrap();
        fs::write(app.join("public/index.html"), "<h1>ok</h1>").unwrap();
        fs::write(
            app.join("wrangler.json"),
            r#"{
              "name": "schevia",
              "main": "index.js",
              "compatibility_date": "2026-11-27",
              "assets": {
                "directory": "public",
                "run_worker_first": ["/api/*", "/mcp", "/mcp/"],
                "not_found_handling": "single-page-application"
              },
              "durable_objects": {
                "bindings": [
                  { "name": "APPLICATIONS", "class_name": "Application" }
                ]
              }
            }"#,
        )
        .unwrap();
        write_oci_config(
            &dir,
            serde_json::json!({
                "process": {
                    "user": { "uid": 0, "gid": 0 },
                    "args": ["/app/index.js"],
                    "env": [],
                    "cwd": "/app"
                },
                "annotations": {
                    "io.kubernetes.cri.sandbox-namespace": "homelab-schevia-workerd"
                }
            }),
        );

        let spec = load_oci_bundle(&dir).unwrap();
        assert_eq!(spec.assets_binding, None);
        assert_eq!(
            spec.assets_run_worker_first,
            AssetsRunWorkerFirst::Patterns(vec![
                "/api/*".to_string(),
                "/mcp".to_string(),
                "/mcp/".to_string()
            ])
        );
        assert_eq!(
            spec.assets_not_found_handling.as_deref(),
            Some("single-page-application")
        );
        assert_eq!(
            spec.durable_objects,
            vec![DurableObjectBinding {
                binding: "APPLICATIONS".to_string(),
                class_name: "Application".to_string(),
                scope: "homelab-schevia-workerd/schevia/Application".to_string(),
            }]
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
