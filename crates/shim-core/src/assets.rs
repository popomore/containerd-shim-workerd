use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use axum::routing::get;
use tokio::net::TcpListener;
use tokio::sync::RwLock;

use crate::error::Result;

/// Maps each `task_id` to its canonical static assets root directory inside the mounted rootfs.
#[derive(Debug, Default, Clone)]
pub struct AssetRouter {
    roots: Arc<RwLock<HashMap<String, PathBuf>>>,
}

impl AssetRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, task_id: String, root: PathBuf) {
        if let Ok(canon) = std::fs::canonicalize(&root) {
            self.roots.write().await.insert(task_id, canon);
        }
    }

    pub async fn remove(&self, task_id: &str) {
        self.roots.write().await.remove(task_id);
    }
}

#[derive(Clone)]
struct InternalState {
    control_token: String,
    assets: AssetRouter,
}

/// Spawns the shim-local internal HTTP service used by `workerd`'s embedded Host Dispatcher
/// to serve per-Pod Static `ASSETS` (and future internal bindings).
pub async fn spawn_internal_service(
    control_token: String,
    assets: AssetRouter,
) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let state = InternalState {
        control_token,
        assets,
    };

    let app = Router::new()
        .route("/_internal/assets/{task_id}", get(serve_asset_root).head(serve_asset_root))
        .route("/_internal/assets/{task_id}/", get(serve_asset_root).head(serve_asset_root))
        .route(
            "/_internal/assets/{task_id}/{*rel_path}",
            get(serve_asset_path).head(serve_asset_path),
        )
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    Ok(addr)
}

async fn serve_asset_root(
    State(state): State<InternalState>,
    method: Method,
    headers: HeaderMap,
    AxumPath(task_id): AxumPath<String>,
) -> Response<Body> {
    serve_asset_inner(state, method, headers, task_id, String::new()).await
}

async fn serve_asset_path(
    State(state): State<InternalState>,
    method: Method,
    headers: HeaderMap,
    AxumPath((task_id, rel_path)): AxumPath<(String, String)>,
) -> Response<Body> {
    serve_asset_inner(state, method, headers, task_id, rel_path).await
}

async fn serve_asset_inner(
    state: InternalState,
    method: Method,
    headers: HeaderMap,
    task_id: String,
    rel_path: String,
) -> Response<Body> {
    let expected = format!("Bearer {}", state.control_token);
    let authorized = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|v| v == expected)
        .unwrap_or(false);
    if !authorized {
        return simple_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let Some(root) = state.assets.roots.read().await.get(&task_id).cloned() else {
        return simple_response(StatusCode::NOT_FOUND, "assets not configured");
    };

    let rel = rel_path.trim_start_matches('/');
    let mut candidate = if rel.is_empty() {
        root.join("index.html")
    } else {
        root.join(rel)
    };
    if candidate.is_dir() {
        candidate = candidate.join("index.html");
    }

    let Ok(canon) = std::fs::canonicalize(&candidate) else {
        return simple_response(StatusCode::NOT_FOUND, "not found");
    };
    if !canon.starts_with(&root) || !canon.is_file() {
        return simple_response(StatusCode::FORBIDDEN, "forbidden");
    }

    let content_type = mime_for_path(&canon);
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type))
            .body(Body::empty())
            .unwrap();
    }

    match tokio::fs::read(&canon).await {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type))
            .body(Body::from(bytes))
            .unwrap(),
        Err(_) => simple_response(StatusCode::INTERNAL_SERVER_ERROR, "read failed"),
    }
}

fn simple_response(status: StatusCode, msg: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .body(Body::from(msg))
        .unwrap()
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" | "cjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        "txt" | "md" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
