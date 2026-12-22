use std::fmt;

/// Why the durable journal could not be opened, read or written. It holds only text, so it can
/// cross a foreign-function boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableError {
    /// The storage root could not be used.
    Storage(String),
    /// turso failed.
    Database(String),
    /// A stored value could not be read back.
    Corrupt(String),
    /// The apprentice's journal failed after the store opened.
    Journal(String),
}

impl fmt::Display for DurableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DurableError::Storage(why) => write!(f, "the storage root cannot be used: {why}"),
            DurableError::Database(why) => write!(f, "the journal database failed: {why}"),
            DurableError::Corrupt(why) => write!(f, "the journal holds a bad value: {why}"),
            DurableError::Journal(why) => write!(f, "the apprentice's journal failed: {why}"),
        }
    }
}

impl std::error::Error for DurableError {}

impl From<turso_core::LimboError> for DurableError {
    fn from(error: turso_core::LimboError) -> DurableError {
        DurableError::Database(error.to_string())
    }
}
