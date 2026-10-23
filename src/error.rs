/// Possible WAL errors
#[derive(Debug)]
pub enum Error {
    /// I/O error
    Io(std::io::Error),

    /// Payload of 4 GiB was exceeded
    PayloadLimitExceeded,
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "{e:?}"),
            Self::PayloadLimitExceeded => f.write_str("PayloadLimitExceeded"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::PayloadLimitExceeded => None,
        }
    }
}

/// WAL result helper
pub type Result<T> = std::result::Result<T, Error>;
