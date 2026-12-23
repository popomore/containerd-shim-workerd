use thiserror::Error;

#[derive(Debug, Error)]
pub enum ShimError {
    #[error("task not found: {0}")]
    TaskNotFound(String),

    #[error("task already exists: {0}")]
    TaskAlreadyExists(String),

    #[error("invalid task state transition for {task_id}: {reason}")]
    InvalidState { task_id: String, reason: String },

    #[error("invalid OCI bundle at {path}: {reason}")]
    InvalidBundle { path: String, reason: String },

    #[error("workerd backend error: {0}")]
    Backend(String),

    #[error(
        "memory pool budget exceeded: requested {requested_mb}MiB, available {available_mb}MiB"
    )]
    MemoryBudgetExceeded {
        requested_mb: u64,
        available_mb: u64,
    },

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, ShimError>;
