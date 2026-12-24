//! The three families of event kind: [`MetaKind`], [`SystemKind`] and [`UserKind`].

use std::fmt;

use event_sorcerer_wire::kinds::is_subscription_kind;
use event_sorcerer_wire::kinds::SUBSCRIPTION_KIND_PREFIX;

pub use event_sorcerer_wire::kinds::SystemKind;

/// The kind of a [`MetaEvent`](crate::MetaEvent): one of the control documents that the
/// server sends about a subscription. Meta events are not in any log, and a client can never
/// publish one; the server rejects every published kind under `es.subscription.`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetaKind {
    /// `es.subscription.caught-up`: the history is done, and live events follow.
    CaughtUp,
    /// `es.subscription.current-rows`: a pass of a projection type's current rows starts.
    CurrentRows,
    /// `es.subscription.end`: the subscription has ended.
    End,
    /// `es.subscription.event-expired`: an event expired.
    EventExpired,
    /// `es.subscription.error`: the subscription failed, and has ended.
    Error,
}

impl MetaKind {
    /// Every meta kind.
    pub const ALL: [MetaKind; 5] = [
        MetaKind::CaughtUp,
        MetaKind::CurrentRows,
        MetaKind::End,
        MetaKind::EventExpired,
        MetaKind::Error,
    ];

    /// The kind's name, such as `es.subscription.caught-up`.
    pub fn as_str(self) -> &'static str {
        match self {
            MetaKind::CaughtUp => "es.subscription.caught-up",
            MetaKind::CurrentRows => "es.subscription.current-rows",
            MetaKind::End => "es.subscription.end",
            MetaKind::EventExpired => "es.subscription.event-expired",
            MetaKind::Error => "es.subscription.error",
        }
    }

    /// The meta kind named `kind`, or `None` if `kind` is not one.
    pub fn parse(kind: &str) -> Option<MetaKind> {
        MetaKind::ALL.into_iter().find(|k| k.as_str() == kind)
    }
}

impl fmt::Display for MetaKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An application's own event kind: any non-empty name that is neither a [`MetaKind`], nor under
/// the `es.subscription.` prefix, nor a [`SystemKind`].
///
/// [`UserKind::new`] enforces that, but decoding does not: an event that the server logged before
/// it reserved the `es.subscription.` prefix decodes as a [`UserEvent`](crate::UserEvent) with its
/// kind as logged.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UserKind(String);

impl UserKind {
    /// `kind`, if it is a user kind.
    pub fn new(kind: impl Into<String>) -> Result<UserKind, KindError> {
        let kind = kind.into();
        if kind.is_empty() {
            return Err(KindError::Empty);
        }
        if is_subscription_kind(&kind) {
            return Err(KindError::Reserved(kind));
        }
        if let Some(system) = SystemKind::parse(&kind) {
            return Err(KindError::System(system));
        }
        Ok(UserKind(kind))
    }

    /// A kind as the server logged it, without the checks of [`UserKind::new`]. Decoding uses it
    /// for a kind that is not a system kind.
    pub(crate) fn logged(kind: String) -> UserKind {
        UserKind(kind)
    }

    /// The kind's name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for UserKind {
    type Error = KindError;

    fn try_from(kind: String) -> Result<UserKind, KindError> {
        UserKind::new(kind)
    }
}

impl TryFrom<&str> for UserKind {
    type Error = KindError;

    fn try_from(kind: &str) -> Result<UserKind, KindError> {
        UserKind::new(kind)
    }
}

impl AsRef<str> for UserKind {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UserKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a name is not a [`UserKind`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KindError {
    /// The name is empty.
    Empty,
    /// The name is under the `es.subscription.` prefix, which the meta kinds use.
    Reserved(String),
    /// The name is a system kind.
    System(SystemKind),
}

impl fmt::Display for KindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KindError::Empty => f.write_str("an event kind must not be empty"),
            KindError::Reserved(kind) => write!(
                f,
                "event kind {kind:?} is under the reserved prefix {SUBSCRIPTION_KIND_PREFIX}"
            ),
            KindError::System(kind) => write!(f, "event kind {kind} is a system kind"),
        }
    }
}

impl std::error::Error for KindError {}

/// The kind of an event that is in a log: [`SystemKind`] or [`UserKind`]. Sealed; it exists so
/// that [`LogEvent`](crate::LogEvent) and [`EventBuilder`](crate::EventBuilder) can serve both.
pub trait LogKind: sealed::Sealed + Clone + fmt::Debug + PartialEq {
    /// The `es-event-kind` value.
    fn name(&self) -> &str;
}

impl LogKind for SystemKind {
    fn name(&self) -> &str {
        self.as_str()
    }
}

impl LogKind for UserKind {
    fn name(&self) -> &str {
        self.as_str()
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::SystemKind {}
    impl Sealed for super::UserKind {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_kinds_parse_back_and_sit_under_the_reserved_prefix() {
        for kind in MetaKind::ALL {
            assert_eq!(MetaKind::parse(kind.as_str()), Some(kind));
            assert!(is_subscription_kind(kind.as_str()));
        }
        assert_eq!(MetaKind::parse("es.subscription.other"), None);
    }

    #[test]
    fn a_user_kind_refuses_meta_reserved_system_and_empty_names() {
        for meta in MetaKind::ALL {
            assert_eq!(
                UserKind::new(meta.as_str()),
                Err(KindError::Reserved(meta.as_str().to_string()))
            );
        }
        assert!(matches!(
            UserKind::new("es.subscription.anything"),
            Err(KindError::Reserved(_))
        ));
        for system in SystemKind::ALL {
            assert_eq!(
                UserKind::try_from(system.as_str()),
                Err(KindError::System(system))
            );
        }
        assert_eq!(UserKind::new(""), Err(KindError::Empty));
    }

    #[test]
    fn a_user_kind_accepts_an_application_name() {
        for name in [
            "order.placed",
            "acks",
            "es.evict",
            "es.acks",
            "es.subscriptions",
        ] {
            assert_eq!(UserKind::new(name).expect(name).as_str(), name);
        }
    }
}
