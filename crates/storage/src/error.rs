/// Errors a storage engine can return.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("data is corrupted: {0}")]
    Corrupted(String),
}

/// Shorthand for results that use this crate's error.
pub type Result<T> = std::result::Result<T, Error>;