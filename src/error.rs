//! Error type for ondaDB.
//!
//! `OndaError::code()` returns the same integer a C caller would see.

use std::fmt;

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, OndaError>;

/// Errors returned by ondaDB operations.
///
#[derive(Debug)]
#[non_exhaustive]
pub enum OndaError {
    /// Out-of-memory / allocation failure.
    Memory(String),
    /// Invalid arguments passed to an API.
    InvalidArgs(String),
    /// Key (or other entity) not found.
    NotFound,
    /// Underlying I/O failure.
    Io(std::io::Error),
    /// On-disk data failed an integrity check (checksum / magic / framing).
    Corruption(String),
    /// Entity already exists (e.g. column family).
    Exists(String),
    /// Transaction conflict (serialization / write-write).
    Conflict(String),
    /// Value or request exceeds a hard size limit.
    TooLarge(String),
    /// A configured memory limit was reached.
    MemoryLimit(String),
    /// The database handle is invalid or closed.
    InvalidDb(String),
    /// A resource is locked.
    Locked(String),
    /// The database (or column family) is read-only.
    ReadOnly(String),
    /// A resource is busy (e.g. compaction in progress).
    Busy(String),
    /// The database hit an unrecoverable durability failure (a failed fsync or
    /// background flush) and fail-stopped: writes are rejected until the
    /// database is reopened. Reads keep working.
    Poisoned(String),
    /// Bytes are well-formed but name a format feature this binary does not
    /// implement (an unknown capability bit, footer flag, record kind or aux
    /// section). Distinct from [`OndaError::Corruption`], which means the bytes
    /// contradict a format this binary *does* implement.
    UnsupportedFormat(String),
    /// The automatic upgrade of an ondaDB 0.9 directory to yoloDB format
    /// epoch 1 cannot handle this database as it stands — tables on a
    /// non-default tier or an object store, for instance. Nothing was written;
    /// the message says what to change. Distinct from
    /// [`OndaError::UnsupportedFormat`], which refuses the bytes themselves.
    FormatUpgradeUnsupported(String),
    /// The value is not a wide-column entity frame (see [`crate::entity`]): a
    /// plain value, an unknown frame version, or a frame whose structure does
    /// not hold. Distinct from [`OndaError::Corruption`], which an entity read
    /// reports only for a structurally sound frame with a bad checksum.
    NotEntity(String),
    /// The API and the database's sequence mode do not match: an allocating
    /// write (`Txn::commit`, `DB::put`, ingestion) on a managed-sequence
    /// database, or a managed API (`Txn::commit_at`, `DB::begin_at`,
    /// `DB::set_discard_seq`) on one that allocates its own sequences.
    /// wavesdb's `ErrManagedMode`.
    ManagedMode(String),
    /// A managed-sequence database refused a sequence its caller chose: a
    /// commit at or below the visible sequence or the transaction's own read
    /// sequence, a read above the visible sequence, a discard floor that
    /// would move backwards, pass the visible sequence or strand a live
    /// reader, or a commit that would need more than one sequence. Nothing
    /// was consumed. wavesdb's `ErrSequenceRejected`.
    SequenceRejected(String),
    /// A read named a sequence below the managed discard floor: that history
    /// may already have been reclaimed, so it is refused rather than
    /// answered from whatever compaction happened to leave. wavesdb's
    /// `ErrHistoryDiscarded`.
    HistoryDiscarded(String),
    /// Unclassified error.
    Unknown(String),
}

impl OndaError {
    /// Numeric error code
    pub fn code(&self) -> i32 {
        match self {
            OndaError::Memory(_) => -1,
            OndaError::InvalidArgs(_) => -2,
            OndaError::NotFound => -3,
            OndaError::Io(_) => -4,
            OndaError::Corruption(_) => -5,
            OndaError::Exists(_) => -6,
            OndaError::Conflict(_) => -7,
            OndaError::TooLarge(_) => -8,
            OndaError::MemoryLimit(_) => -9,
            OndaError::InvalidDb(_) => -10,
            OndaError::Unknown(_) => -11,
            OndaError::Locked(_) => -12,
            OndaError::ReadOnly(_) => -13,
            OndaError::Busy(_) => -14,
            OndaError::Poisoned(_) => -15,
            OndaError::UnsupportedFormat(_) => -16,
            OndaError::FormatUpgradeUnsupported(_) => -17,
            OndaError::NotEntity(_) => -18,
            OndaError::ManagedMode(_) => -19,
            OndaError::SequenceRejected(_) => -20,
            OndaError::HistoryDiscarded(_) => -21,
        }
    }

    /// An equivalent, independently owned copy of this error.
    ///
    /// `OndaError` is deliberately not `Clone` — it wraps [`std::io::Error`],
    /// which is not — but a batched read has to hand *one* source failure to
    /// *every* key whose resolution needed that source (see
    /// [`crate::DB::multi_get`]). The variant, the message, and an I/O error's
    /// kind survive; only an `io::Error`'s original payload type is flattened
    /// to its string form.
    pub(crate) fn duplicate(&self) -> OndaError {
        match self {
            OndaError::Memory(m) => OndaError::Memory(m.clone()),
            OndaError::InvalidArgs(m) => OndaError::InvalidArgs(m.clone()),
            OndaError::NotFound => OndaError::NotFound,
            OndaError::Io(e) => OndaError::Io(std::io::Error::new(e.kind(), e.to_string())),
            OndaError::Corruption(m) => OndaError::Corruption(m.clone()),
            OndaError::Exists(m) => OndaError::Exists(m.clone()),
            OndaError::Conflict(m) => OndaError::Conflict(m.clone()),
            OndaError::TooLarge(m) => OndaError::TooLarge(m.clone()),
            OndaError::MemoryLimit(m) => OndaError::MemoryLimit(m.clone()),
            OndaError::InvalidDb(m) => OndaError::InvalidDb(m.clone()),
            OndaError::Locked(m) => OndaError::Locked(m.clone()),
            OndaError::ReadOnly(m) => OndaError::ReadOnly(m.clone()),
            OndaError::Busy(m) => OndaError::Busy(m.clone()),
            OndaError::Poisoned(m) => OndaError::Poisoned(m.clone()),
            OndaError::Unknown(m) => OndaError::Unknown(m.clone()),
            OndaError::UnsupportedFormat(m) => OndaError::UnsupportedFormat(m.clone()),
            OndaError::FormatUpgradeUnsupported(m) => {
                OndaError::FormatUpgradeUnsupported(m.clone())
            }
            OndaError::NotEntity(m) => OndaError::NotEntity(m.clone()),
            OndaError::ManagedMode(m) => OndaError::ManagedMode(m.clone()),
            OndaError::SequenceRejected(m) => OndaError::SequenceRejected(m.clone()),
            OndaError::HistoryDiscarded(m) => OndaError::HistoryDiscarded(m.clone()),
        }
    }

    /// Reconstruct an error from a numeric code (used when a code is passed
    /// across threads, e.g. WAL group-commit follower results).  Detail is lost;
    /// `0` maps to [`OndaError::Unknown`] since it is not an error code.
    pub fn from_code(code: i32) -> OndaError {
        match code {
            -1 => OndaError::Memory(String::new()),
            -2 => OndaError::InvalidArgs(String::new()),
            -3 => OndaError::NotFound,
            -4 => OndaError::Io(std::io::Error::other("io error")),
            -5 => OndaError::Corruption(String::new()),
            -6 => OndaError::Exists(String::new()),
            -7 => OndaError::Conflict(String::new()),
            -8 => OndaError::TooLarge(String::new()),
            -9 => OndaError::MemoryLimit(String::new()),
            -10 => OndaError::InvalidDb(String::new()),
            -12 => OndaError::Locked(String::new()),
            -13 => OndaError::ReadOnly(String::new()),
            -14 => OndaError::Busy(String::new()),
            -15 => OndaError::Poisoned(String::new()),
            -16 => OndaError::UnsupportedFormat(String::new()),
            -17 => OndaError::FormatUpgradeUnsupported(String::new()),
            -18 => OndaError::NotEntity(String::new()),
            -19 => OndaError::ManagedMode(String::new()),
            -20 => OndaError::SequenceRejected(String::new()),
            -21 => OndaError::HistoryDiscarded(String::new()),
            _ => OndaError::Unknown(format!("code {code}")),
        }
    }

    /// Short stable kind string, useful in tests and logs.
    pub fn kind(&self) -> &'static str {
        match self {
            OndaError::Memory(_) => "memory",
            OndaError::InvalidArgs(_) => "invalid_args",
            OndaError::NotFound => "not_found",
            OndaError::Io(_) => "io",
            OndaError::Corruption(_) => "corruption",
            OndaError::Exists(_) => "exists",
            OndaError::Conflict(_) => "conflict",
            OndaError::TooLarge(_) => "too_large",
            OndaError::MemoryLimit(_) => "memory_limit",
            OndaError::InvalidDb(_) => "invalid_db",
            OndaError::Locked(_) => "locked",
            OndaError::ReadOnly(_) => "readonly",
            OndaError::Busy(_) => "busy",
            OndaError::Poisoned(_) => "poisoned",
            OndaError::UnsupportedFormat(_) => "unsupported_format",
            OndaError::FormatUpgradeUnsupported(_) => "format_upgrade_unsupported",
            OndaError::NotEntity(_) => "not_entity",
            OndaError::ManagedMode(_) => "managed_mode",
            OndaError::SequenceRejected(_) => "sequence_rejected",
            OndaError::HistoryDiscarded(_) => "history_discarded",
            OndaError::Unknown(_) => "unknown",
        }
    }
}

impl fmt::Display for OndaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OndaError::Memory(m) => write!(f, "memory error: {m}"),
            OndaError::InvalidArgs(m) => write!(f, "invalid arguments: {m}"),
            OndaError::NotFound => write!(f, "not found"),
            OndaError::Io(e) => write!(f, "io error: {e}"),
            OndaError::Corruption(m) => write!(f, "corruption: {m}"),
            OndaError::Exists(m) => write!(f, "already exists: {m}"),
            OndaError::Conflict(m) => write!(f, "transaction conflict: {m}"),
            OndaError::TooLarge(m) => write!(f, "too large: {m}"),
            OndaError::MemoryLimit(m) => write!(f, "memory limit reached: {m}"),
            OndaError::InvalidDb(m) => write!(f, "invalid database: {m}"),
            OndaError::Locked(m) => write!(f, "locked: {m}"),
            OndaError::ReadOnly(m) => write!(f, "read-only: {m}"),
            OndaError::Busy(m) => write!(f, "busy: {m}"),
            OndaError::Poisoned(m) => {
                write!(f, "poisoned (fail-stop after durability failure): {m}")
            }
            OndaError::UnsupportedFormat(m) => write!(f, "unsupported format: {m}"),
            OndaError::FormatUpgradeUnsupported(m) => {
                write!(f, "format upgrade unsupported: {m}")
            }
            OndaError::NotEntity(m) => write!(f, "not an entity: {m}"),
            OndaError::ManagedMode(m) => write!(f, "managed sequence mode: {m}"),
            OndaError::SequenceRejected(m) => write!(f, "sequence rejected: {m}"),
            OndaError::HistoryDiscarded(m) => write!(f, "history discarded: {m}"),
            OndaError::Unknown(m) => write!(f, "unknown error: {m}"),
        }
    }
}

impl std::error::Error for OndaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            OndaError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for OndaError {
    fn from(e: std::io::Error) -> Self {
        OndaError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes() {
        assert_eq!(OndaError::Memory(String::new()).code(), -1);
        assert_eq!(OndaError::InvalidArgs(String::new()).code(), -2);
        assert_eq!(OndaError::NotFound.code(), -3);
        assert_eq!(OndaError::Corruption(String::new()).code(), -5);
        assert_eq!(OndaError::Conflict(String::new()).code(), -7);
        assert_eq!(OndaError::Busy(String::new()).code(), -14);
        assert_eq!(OndaError::UnsupportedFormat("m".into()).code(), -16);
        assert_eq!(OndaError::from_code(-16).kind(), "unsupported_format");
        assert!(format!("{}", OndaError::UnsupportedFormat("m".into()))
            .starts_with("unsupported format"));
        assert_eq!(OndaError::NotEntity("m".into()).code(), -18);
        assert_eq!(OndaError::from_code(-18).kind(), "not_entity");
        for (e, code, kind) in [
            (OndaError::ManagedMode("m".into()), -19, "managed_mode"),
            (OndaError::SequenceRejected("m".into()), -20, "sequence_rejected"),
            (OndaError::HistoryDiscarded("m".into()), -21, "history_discarded"),
        ] {
            assert_eq!((e.code(), e.kind()), (code, kind));
            assert_eq!(OndaError::from_code(code).kind(), kind);
            assert_eq!(e.duplicate().kind(), kind);
        }
    }

    #[test]
    fn io_error_converts() {
        let io = std::io::Error::other("boom");
        let e: OndaError = io.into();
        assert_eq!(e.code(), -4);
        assert_eq!(e.kind(), "io");
    }
}
