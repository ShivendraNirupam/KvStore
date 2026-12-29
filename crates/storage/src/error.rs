#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupted data: {0}")]
    Corrupted(String),
    #[error("the write-ahead log failed earlier and refuses further writes")]
    Poisoned,
    #[error("{0} is in use by another process")]
    Locked(String),
}

pub type Result<T> = std::result::Result<T, Error>;
