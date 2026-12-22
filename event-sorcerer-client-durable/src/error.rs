use std::fmt;

use event_sorcerer_client_sdk::JournalError;
use event_sorcerer_client_sdk::JournalErrorKind;

/// Why the durable journal could not be opened, read or written. It holds only text and the
/// SDK's [`JournalError`], so it can cross a foreign-function boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableError {
    /// The storage root could not be used, or another journal holds it.
    Storage(String),
    /// turso failed.
    Database(String),
    /// A stored value could not be read back.
    Corrupt(String),
    /// The apprentice's journal failed after the store opened.
    Journal(JournalError),
}

impl fmt::Display for DurableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DurableError::Storage(why) => write!(f, "the storage root cannot be used: {why}"),
            DurableError::Database(why) => write!(f, "the journal database failed: {why}"),
            DurableError::Corrupt(why) => write!(f, "the journal holds a bad value: {why}"),
            DurableError::Journal(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for DurableError {}

impl From<turso_core::LimboError> for DurableError {
    fn from(error: turso_core::LimboError) -> DurableError {
        DurableError::Database(error.to_string())
    }
}

impl From<DurableError> for JournalError {
    fn from(error: DurableError) -> JournalError {
        let kind = match &error {
            DurableError::Corrupt(_) => JournalErrorKind::Corrupt,
            DurableError::Journal(inner) => return inner.clone(),
            DurableError::Storage(_) | DurableError::Database(_) => JournalErrorKind::Io,
        };
        JournalError::new(kind, error.to_string())
    }
}
