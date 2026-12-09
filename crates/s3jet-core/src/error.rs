use thiserror::Error;

#[derive(Debug, Error)]
pub enum S3JetError {
    #[error("invalid S3 URI: {0}")]
    InvalidUri(String),
    #[error("unsafe relative path: {0}")]
    UnsafePath(String),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("authentication error: {0}")]
    Auth(String),
    #[error("HTTP error: {0}")]
    Http(String),
    #[error("S3 error {code}: {message}")]
    S3 { code: String, message: String, status: u16, retryable: bool },
    #[error("XML parse error: {0}")]
    Xml(String),
    #[error("checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("filter error: {0}")]
    Filter(String),
    #[error("operation aborted: {0}")]
    Aborted(String),
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl S3JetError {
    pub fn s3(code: impl Into<String>, message: impl Into<String>, status: u16) -> Self {
        let code = code.into();
        let retryable = matches!(status, 408 | 429 | 500..=599)
            || matches!(code.as_str(), "SlowDown" | "ServiceUnavailable" | "InternalError" | "RequestTimeout" | "Throttling" | "ThrottlingException");
        Self::S3 { code, message: message.into(), status, retryable }
    }

    pub fn is_retryable(&self) -> bool {
        match self {
            Self::S3 { retryable, .. } => *retryable,
            Self::Io(e) => matches!(e.kind(), std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::BrokenPipe),
            Self::Http(_) => true,
            _ => false,
        }
    }

    pub fn s3_code(&self) -> Option<&str> {
        match self { Self::S3 { code, .. } => Some(code), _ => None }
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            Self::InvalidUri(_) | Self::UnsafePath(_) | Self::Filter(_) | Self::Config(_) => 2,
            Self::Auth(_) => 3,
            Self::S3 { status: 404, .. } => 1,
            _ => 1,
        }
    }
}

pub type Result<T> = std::result::Result<T, S3JetError>;
