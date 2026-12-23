use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::Engine;
use oci_spec::runtime::{LinuxNamespaceType, Spec};
use serde::{Deserialize, Serialize};

use crate::error::{Result, ShimError};

const WRANGLER_SCHEMA_JSON: &str = include_str!("../../../schemas/wrangler.schema.json");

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
    pub vars: BTreeMap<String, String>,
    #[serde(default)]
    pub assets: Option<WranglerAssets>,
    #[serde(default)]
    pub r2_buckets: Vec<WranglerR2Bucket>,
    #[serde(default)]
    pub limits: Option<WranglerLimits>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerAssets {
    pub directory: String,
    #[serde(default = "default_assets_binding")]
    pub binding: String,
}

fn default_assets_binding() -> String {
    "ASSETS".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerR2Bucket {
    pub binding: String,
    #[serde(default)]
    pub bucket_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WranglerLimits {
    #[serde(default)]
    pub memory_mb: Option<u64>,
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
    pub container_port: u16,
    pub netns_path: Option<String>,
    pub assets_root: Option<PathBuf>,
    pub assets_binding: Option<String>,
    pub r2_bindings: Vec<String>,
    pub annotations: BTreeMap<String, String>,
}

/// Validates and parses a `wrangler.json` document against `schemas/wrangler.schema.json`.
pub fn parse_and_validate_wrangler_json(raw: &str, path: &Path) -> Result<WranglerConfig> {
    let value: serde_json::Value = serde_json::from_str(raw)?;
    let errors: Vec<String> = wrangler_validator()
        .iter_errors(&value)
        .map(|e| format!("{} ({})", e, e.instance_path()))
        .collect();
    if !errors.is_empty() {
        return Err(ShimError::InvalidBundle {
            path: path.display().to_string(),
            reason: format!("wrangler.json schema validation failed: {}", errors.join("; ")),
        });
    }
    Ok(serde_json::from_value(value)?)
}

/// Quick inspection of standard OCI `config.json` to detect CRI Pod Sandbox containers
/// and extract the Pod's CNI Network Namespace path.
pub fn inspect_oci_container_kind(bundle_dir: impl AsRef<Path>) -> Result<(bool, Option<String>)> {
    let config_path = bundle_dir.as_ref().join("config.json");
    let spec = Spec::load(&config_path).map_err(|e| ShimError::InvalidBundle {
        path: config_path.display().to_string(),
        reason: e.to_string(),
    })?;

    let is_sandbox = spec
        .annotations()
        .as_ref()
        .and_then(|a| a.get("io.kubernetes.cri.container-type"))
        .map(|v| v == "sandbox")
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
    let config_path = bundle_dir.join("config.json");
    let spec = Spec::load(&config_path).map_err(|e| ShimError::InvalidBundle {
        path: config_path.display().to_string(),
        reason: e.to_string(),
    })?;

    let rootfs_rel = spec
        .root()
        .as_ref()
        .map(|r| r.path().as_path())
        .unwrap_or_else(|| Path::new("rootfs"));
    let rootfs_dir = bundle_dir.join(rootfs_rel);

    // Resolve application directory from standard OCI `process.cwd` (WORKDIR), defaulting to `/app`.
    let cwd_rel = spec
        .process()
        .as_ref()
        .map(|p| p.cwd().to_string_lossy().trim_start_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "app".to_string());
    let app_dir = rootfs_dir.join(&cwd_rel);
    if !app_dir.is_dir() {
        return Err(ShimError::InvalidBundle {
            path: app_dir.display().to_string(),
            reason: format!("missing application directory '/{cwd_rel}' in rootfs"),
        });
    }

    // Load and JSON-Schema-validate `wrangler.json` when present.
    let wrangler_path = app_dir.join("wrangler.json");
    let wrangler = if wrangler_path.is_file() {
        let raw = fs::read_to_string(&wrangler_path)?;
        parse_and_validate_wrangler_json(&raw, &wrangler_path)?
    } else {
        WranglerConfig::default()
    };

    let (assets_root, assets_binding) = match &wrangler.assets {
        Some(a) => {
            let dir = app_dir.join(a.directory.trim_start_matches("./"));
            if !dir.is_dir() {
                return Err(ShimError::InvalidBundle {
                    path: dir.display().to_string(),
                    reason: format!("assets.directory '{}' not found", a.directory),
                });
            }
            (Some(dir), Some(a.binding.clone()))
        }
        None => (None, None),
    };

    let mut modules = BTreeMap::new();
    let mut wasm_modules = BTreeMap::new();
    collect_app_files(
        &app_dir,
        &app_dir,
        assets_root.as_deref(),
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
                env.insert(k.to_string(), v.to_string());
            }
        }
    }

    // Standard `PORT` env var (defaults to 8080).
    let container_port = env
        .get("PORT")
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(8080);

    // Prefer OCI cgroup memory limit -> `wrangler.json` `limits.memory_mb` -> 32 MiB default.
    let memory_limit_mb = spec
        .linux()
        .as_ref()
        .and_then(|l| l.resources().as_ref())
        .and_then(|r| r.memory().as_ref())
        .and_then(|m| m.limit())
        .filter(|&bytes| bytes > 0)
        .map(|bytes| ((bytes as u64) / (1024 * 1024)).max(1))
        .or_else(|| wrangler.limits.as_ref().and_then(|l| l.memory_mb))
        .unwrap_or(32);

    let annotations: BTreeMap<String, String> = spec
        .annotations()
        .as_ref()
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();

    Ok(WorkerBundleSpec {
        main_module,
        compatibility_date: wrangler
            .compatibility_date
            .unwrap_or_else(|| "2026-01-01".to_string()),
        compatibility_flags: wrangler.compatibility_flags,
        modules,
        wasm_modules,
        env,
        memory_limit_mb,
        container_port,
        netns_path: extract_netns(&spec),
        assets_root,
        assets_binding,
        r2_bindings: wrangler.r2_buckets.into_iter().map(|b| b.binding).collect(),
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
