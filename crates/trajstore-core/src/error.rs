use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("resource limit: {0}")]
    ResourceLimit(String),
    #[doc(hidden)]
    #[error("query plan fallback: {0}")]
    PlanFallback(String),
    #[error("corrupt store: {0}")]
    CorruptStore(String),
    #[error("store busy")]
    StoreBusy,
    #[error("unsupported operation: {0}")]
    UnsupportedQuery(String),
    #[error("writer failed; close and reopen the store before appending")]
    WriterFailed,
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidInput(_) => "InvalidInput",
            Self::InvalidQuery(_) => "InvalidQuery",
            Self::Conflict(_) => "Conflict",
            Self::NotFound(_) => "NotFound",
            Self::ResourceLimit(_) => "ResourceLimit",
            Self::PlanFallback(_) => "PlanFallback",
            Self::CorruptStore(_) => "CorruptStore",
            Self::StoreBusy => "StoreBusy",
            Self::UnsupportedQuery(_) => "UnsupportedQuery",
            Self::WriterFailed => "WriterFailed",
            Self::Io(_) => "Io",
        }
    }
}

pub(crate) fn corrupt(message: impl Into<String>) -> Error {
    Error::CorruptStore(message.into())
}
