mod linux_shim;

use std::env;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use shim_core::logs::LogRouter;
use shim_core::workerd::{
    CrashPolicy, InMemoryMockBackend, WorkerdBackend, WorkerdProcessBackend,
};
use shim_core::{EngineConfig, SharedShimEngine};
use tokio::net::TcpListener;
use tracing::info;

#[derive(Deserialize)]
struct CreateTaskPayload {
    id: String,
    bundle: PathBuf,
}

#[derive(Deserialize)]
struct KillTaskPayload {
    #[serde(default = "default_exit_code")]
    exit_code: u32,
}

fn default_exit_code() -> u32 {
    143
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let first = args.get(1).map(String::as_str);

    // On Linux, any invocation other than `demo` or `serve` is a containerd Runtime v2 call
    // (e.g. `containerd-shim-workerd-v1 -namespace k8s.io -id ... start`).
    #[cfg(target_os = "linux")]
    if !matches!(first, Some("demo" | "serve")) {
        linux_shim::run_containerd_shim().await;
        return Ok(());
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,shim_core=debug".into()),
        )
        .init();

    let mode = first.unwrap_or("demo");
    let use_real_workerd = args.iter().any(|a| a == "--real-workerd");

    let logs = LogRouter::new();
    let (backend, mock_handle): (Arc<dyn WorkerdBackend>, Option<Arc<InMemoryMockBackend>>) =
        if use_real_workerd {
            let workerd_bin = env::var("WORKERD_BIN").unwrap_or_else(|_| "workerd".to_string());
            let config_capnp = env::var("WORKERD_CONFIG")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("workerd-host/config.capnp"));
            let proc_backend = Arc::new(WorkerdProcessBackend::new(
                PathBuf::from(workerd_bin),
                config_capnp,
                "127.0.0.1:18787".to_string(),
                "dev-shim-token".to_string(),
                logs.clone(),
            ));
            proc_backend.start().await?;
            (proc_backend, None)
        } else {
            let mock = Arc::new(InMemoryMockBackend::new(logs.clone()));
            (mock.clone(), Some(mock))
        };

    let engine = SharedShimEngine::new(
        EngineConfig {
            pool_memory_budget_mb: 512,
            crash_policy: CrashPolicy::Resync,
        },
        backend,
        logs,
    );

    match mode {
        "demo" => run_demo(engine, mock_handle).await?,
        "serve" => run_control_server(engine).await?,
        other => {
            eprintln!(
                "Usage: containerd-shim-workerd-v1 [demo|serve] [--real-workerd]\nUnknown mode: {other}"
            );
            std::process::exit(2);
        }
    }

    Ok(())
}

async fn run_demo(
    engine: SharedShimEngine,
    mock_handle: Option<Arc<InMemoryMockBackend>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let bundle = PathBuf::from("examples/hello-js");
    info!(bundle = %bundle.display(), "running local shared workerd shim demo");

    engine.create_task("pod-hello-1", bundle.clone()).await?;
    engine.create_task("pod-hello-2", bundle).await?;

    let s1 = engine.start_task("pod-hello-1", None).await?;
    let s2 = engine.start_task("pod-hello-2", None).await?;
    let addr1 = s1.listen_addr.unwrap();
    let addr2 = s2.listen_addr.unwrap();

    let client = reqwest::Client::new();
    let r1: serde_json::Value = client
        .get(format!("http://{addr1}/hello"))
        .send()
        .await?
        .json()
        .await?;
    let r2: serde_json::Value = client
        .get(format!("http://{addr2}/status"))
        .send()
        .await?
        .json()
        .await?;

    println!("Pod 1 ({addr1}) response: {}", serde_json::to_string_pretty(&r1)?);
    println!("Pod 2 ({addr2}) response: {}", serde_json::to_string_pretty(&r2)?);

    let updated = engine.restart_task("pod-hello-1").await?;
    println!("Pod 1 rolling update -> generation={}", updated.generation);

    if let Some(mock) = mock_handle {
        mock.simulate_crash().await;
        let recovered = engine.handle_backend_crash().await?;
        println!("Simulated workerd crash -> Resynced {recovered} running Pods");
    }

    let logs = engine.tail_logs("pod-hello-1", 10).await;
    println!("Pod 1 logs ({} entries): {logs:?}", logs.len());

    engine.kill_task("pod-hello-1", 0).await?;
    engine.kill_task("pod-hello-2", 0).await?;
    engine.delete_task("pod-hello-1").await?;
    engine.delete_task("pod-hello-2").await?;
    println!("Demo completed cleanly.");
    Ok(())
}

async fn run_control_server(engine: SharedShimEngine) -> Result<(), Box<dyn std::error::Error>> {
    let app = Router::new()
        .route("/v1/tasks", get(list_tasks).post(create_task))
        .route("/v1/tasks/{id}/start", post(start_task))
        .route("/v1/tasks/{id}/restart", post(restart_task))
        .route("/v1/tasks/{id}/kill", post(kill_task))
        .route("/v1/tasks/{id}", delete(delete_task))
        .route("/v1/tasks/{id}/logs", get(tail_logs))
        .with_state(engine);

    let listener = TcpListener::bind("127.0.0.1:9090").await?;
    info!("local shim control server listening on http://127.0.0.1:9090");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn list_tasks(State(engine): State<SharedShimEngine>) -> Json<serde_json::Value> {
    Json(serde_json::json!(engine.list_tasks().await))
}

async fn create_task(
    State(engine): State<SharedShimEngine>,
    Json(payload): Json<CreateTaskPayload>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    engine
        .create_task(payload.id, payload.bundle)
        .await
        .map(|s| Json(serde_json::json!(s)))
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn start_task(
    State(engine): State<SharedShimEngine>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    engine
        .start_task(&id, None)
        .await
        .map(|s| Json(serde_json::json!(s)))
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn restart_task(
    State(engine): State<SharedShimEngine>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    engine
        .restart_task(&id)
        .await
        .map(|s| Json(serde_json::json!(s)))
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn kill_task(
    State(engine): State<SharedShimEngine>,
    Path(id): Path<String>,
    Json(payload): Json<KillTaskPayload>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    engine
        .kill_task(&id, payload.exit_code)
        .await
        .map(|s| Json(serde_json::json!(s)))
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn delete_task(
    State(engine): State<SharedShimEngine>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    engine
        .delete_task(&id)
        .await
        .map(|s| Json(serde_json::json!(s)))
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

async fn tail_logs(
    State(engine): State<SharedShimEngine>,
    Path(id): Path<String>,
) -> Json<serde_json::Value> {
    Json(serde_json::json!(engine.tail_logs(&id, 100).await))
}
