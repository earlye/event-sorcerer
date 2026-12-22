//! The durable tier of the event-sorcerer client: a turso-backed [`Journal`] for the client SDK's
//! [`Apprentice`].
//!
//! [`TursoJournal`] keeps the apprentice's group id, target bound, position counter, unanswered
//! published events and subscriptions in a turso database under a storage root that the caller
//! supplies. [`open_apprentice`] opens the journal and makes an apprentice from it in one call.
//! A restarted apprentice that opens the same root has the same group id, continues its
//! positions, and sends its unanswered events again when [`Apprentice::drain`] runs.
//!
//! This crate is separate from `event-sorcerer-client-sdk` so that consumers of the thin client
//! do not compile turso. See `docs/adr/0002-bind-one-engine-do-not-port-apprentices.md`.

mod error;
mod store;

pub use error::DurableError;
use event_sorcerer_client_sdk::Apprentice;
use event_sorcerer_client_sdk::Connection;
pub use store::TursoJournal;

/// Opens (or creates) the journal under `storage_root`, and makes an [`Apprentice`] on
/// `connection` that it keeps. `target_bound` applies only when the journal does not hold a
/// target bound yet; see [`Connection::apprentice_with_journal`].
pub async fn open_apprentice(
    connection: &Connection,
    storage_root: impl AsRef<std::path::Path>,
    target_bound: usize,
) -> Result<Apprentice, DurableError> {
    let journal = TursoJournal::open(storage_root)?;
    connection
        .apprentice_with_journal(target_bound, std::sync::Arc::new(journal))
        .await
        .map_err(|e| DurableError::Journal(e.message().to_string()))
}
