//! The clear's journal for a family's detached parts (yolodb-format
//! `spec/semantics.md` § Clearing a family).
//!
//! A clear removes the family's detached parts, as a drop does, but only
//! once its catalog change is durable — and a crash between the two used to
//! leave `detached/` behind the cleared family, attachable again, and in the
//! way of the next detach of the same partition (a complete `detached/<p>` is
//! never overwritten). So the clear moves `detached` aside first:
//!
//! 1. once the family is flushed and quiesced (no commit, no flush, no
//!    compaction), it picks a **witness**: something of the old incarnation
//!    that its own edit changes (`Witness`);
//! 2. renames `detached` to `detached.clearing-<witness>` and fsyncs the
//!    family directory;
//! 3. makes its catalog change durable;
//! 4. removes the journal and fsyncs the directory.
//!
//! A read-write open resolves what a crash left (`resolve`) from the catalog
//! alone: a witness the catalog no longer holds belongs to a clear that
//! committed, and the journal goes; one it still holds belongs to a clear
//! that did not, and the journal is renamed back to `detached`. The rule and
//! the name are yolodb-format `spec/epoch1.md` § A clear's detached parts. Either way the family is either cleared with
//! its parts gone or untouched with its parts intact. wavesdb writes and
//! resolves the same name by the same rule, so either engine finishes the
//! other's clear.

use std::path::{Path, PathBuf};

use crate::error::{OndaError, Result};

/// The prefix of a journal directory's name.
pub(crate) const PREFIX: &str = "detached.clearing-";

/// What a clear's edit changes, named in its journal (spec § A clear's
/// detached parts).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Witness {
    /// `u<id>`: the unified layout, where the edit replaces the family's
    /// unified id `id` (a cleared family never keeps its old id:
    /// `DbInner::choose_unified_id` avoids it).
    Unified(u64),
    /// `t<id>`: the per-family layout, the family holding tables, `id` the
    /// highest of them; the edit's `RemoveTables` removes it.
    Table(u64),
    /// `none`: the per-family layout, the family holding no table. Flushed
    /// and without a table, the old incarnation holds no record, so the
    /// catalog is the same before and after the edit and either outcome is
    /// the cleared family: the open always removes the journal.
    None,
}

impl Witness {
    /// The witness of a clear of a family whose unified id is `id` and whose
    /// highest table id is `top`, in the given layout.
    pub(crate) fn of(unified: bool, id: u64, top: Option<u64>) -> Witness {
        match (unified, top) {
            (true, _) => Witness::Unified(id),
            (false, Some(top)) => Witness::Table(top),
            (false, None) => Witness::None,
        }
    }

    fn token(self) -> String {
        match self {
            Witness::Unified(id) => format!("u{id}"),
            Witness::Table(id) => format!("t{id}"),
            Witness::None => "none".to_string(),
        }
    }

    /// The witness a journal's name carries; `None` for a name that is no
    /// witness of the three forms (decimal, no sign, no leading zero).
    fn parse(token: &str) -> Option<Witness> {
        if token == "none" {
            return Some(Witness::None);
        }
        let (kind, digits) = token.split_at_checked(1)?;
        let canonical = !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && (digits == "0" || !digits.starts_with('0'));
        let id: u64 = digits.parse().ok().filter(|_| canonical)?;
        match kind {
            "u" => Some(Witness::Unified(id)),
            "t" => Some(Witness::Table(id)),
            _ => None,
        }
    }
}

/// The journal's directory name for `witness`.
pub(crate) fn name(witness: Witness) -> String {
    format!("{PREFIX}{}", witness.token())
}

/// Why [`ClearJournal::begin`] failed: before `detached` was moved, or after.
#[derive(Debug)]
pub(crate) enum BeginError {
    NotMoved(OndaError),
    Moved(OndaError),
}

/// A clear's `detached` directory, moved aside until its catalog change is
/// durable. `path` is `None` when the family had no detached parts.
pub(crate) struct ClearJournal {
    family_dir: PathBuf,
    path: Option<PathBuf>,
}

impl ClearJournal {
    /// Step 2: move `<family_dir>/detached` to the journal for `witness`,
    /// durably. Nothing is moved when there is no `detached`.
    ///
    /// An error before the rename leaves everything as it was
    /// (`BeginError::NotMoved`). One after it (the directory fsync) leaves
    /// the journal in place with its durability unknown
    /// (`BeginError::Moved`): renaming it back could be just as undurable, so
    /// the caller fail-stops and the next open resolves it from the catalog.
    pub(crate) fn begin(family_dir: &Path, witness: Witness) -> std::result::Result<ClearJournal, BeginError> {
        let detached = family_dir.join("detached");
        let path = match std::fs::symlink_metadata(&detached) {
            Ok(meta) if meta.is_dir() => {
                let journal = family_dir.join(name(witness));
                std::fs::rename(&detached, &journal).map_err(|e| BeginError::NotMoved(e.into()))?;
                crate::util::fault::check(crate::util::fault::Call::Sync)
                    .map_err(OndaError::from)
                    .and_then(|()| crate::util::sync_dir(family_dir))
                    .map_err(BeginError::Moved)?;
                Some(journal)
            }
            Ok(_) => {
                return Err(BeginError::NotMoved(OndaError::Corruption(format!(
                    "{} exists and is not a directory",
                    detached.display()
                ))))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(BeginError::NotMoved(e.into())),
        };
        Ok(ClearJournal {
            family_dir: family_dir.to_path_buf(),
            path,
        })
    }

    /// The clear failed before its catalog change: put `detached` back. If
    /// that fails too, the next read-write open does it (the catalog still
    /// holds the witness, or the witness is `none` and the parts go as for a
    /// clear), so the error is only logged.
    pub(crate) fn undo(self) {
        let Some(journal) = self.path else { return };
        let restored = std::fs::rename(&journal, self.family_dir.join("detached"))
            .map_err(OndaError::from)
            .and_then(|()| crate::util::sync_dir(&self.family_dir));
        if let Err(e) = restored {
            crate::util::log_warn(&format!(
                "{}: could not restore detached parts after a failed clear ({e}); the next \
                 read-write open restores them",
                journal.display()
            ));
        }
    }

    /// The edit failed with its durability unknown (the database fail-stopped):
    /// the journal stays as it is, for the next read-write open to resolve
    /// from the catalog it finds.
    pub(crate) fn leave(self) {
        if let Some(journal) = self.path {
            crate::util::log_warn(&format!(
                "{}: a clear failed with its catalog change possibly durable; the next \
                 read-write open resolves its detached parts",
                journal.display()
            ));
        }
    }

    /// Step 4: the catalog change is durable, so the parts go. A failure is
    /// logged, never returned: the clear has happened, and the next
    /// read-write open removes what is left.
    pub(crate) fn finish(self) {
        let Some(journal) = self.path else { return };
        let removed = std::fs::remove_dir_all(&journal)
            .map_err(OndaError::from)
            .and_then(|()| crate::util::sync_dir(&self.family_dir));
        if let Err(e) = removed {
            crate::util::log_warn(&format!(
                "{}: could not remove a cleared family's detached parts ({e}); the next \
                 read-write open removes them",
                journal.display()
            ));
        }
    }
}

/// What a read-write open does with the journal in `family_dir`, a family
/// whose unified id is `id` and which holds the tables `holds_table` says:
/// remove it when the clear that made it committed (its witness is gone from
/// the catalog, or is `none`), rename it back to `detached` otherwise.
/// Returns whether there was one.
///
/// No clear leaves a journal beside a `detached`, nor two journals in one
/// family (a family being cleared takes no detach, and a clear resolves
/// before it can start another), and no writer names a witness of another
/// form: each of those is `Corruption`, since guessing which parts belong to
/// which state could keep a cleared family's parts or delete a live one's.
pub(crate) fn resolve(family_dir: &Path, id: u64, holds_table: impl Fn(u64) -> bool) -> Result<bool> {
    let entries = match std::fs::read_dir(family_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    let mut journals = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Some(token) = entry.file_name().to_str().and_then(|n| n.strip_prefix(PREFIX)) {
            journals.push((entry.path(), token.to_string()));
        }
    }
    let Some((path, token)) = journals.pop() else {
        return Ok(false);
    };
    if let Some((other, _)) = journals.first() {
        return Err(OndaError::Corruption(format!(
            "{} and {}: two clears' detached parts in one family, which no clear leaves",
            path.display(),
            other.display()
        )));
    }
    let witness = Witness::parse(&token).ok_or_else(|| {
        OndaError::Corruption(format!(
            "{}: not a clear's witness (u<id>, t<id> or none)",
            path.display()
        ))
    })?;
    let committed = match witness {
        Witness::Unified(old) => id != old,
        Witness::Table(top) => !holds_table(top),
        Witness::None => true,
    };
    if committed {
        std::fs::remove_dir_all(&path)?;
        crate::util::sync_dir(family_dir)?;
        return Ok(true);
    }
    let detached = family_dir.join("detached");
    if std::fs::symlink_metadata(&detached).is_ok() {
        return Err(OndaError::Corruption(format!(
            "{}: a clear that never committed left its detached parts beside a live {}, \
             which no clear leaves",
            path.display(),
            detached.display()
        )));
    }
    std::fs::rename(&path, &detached)?;
    crate::util::sync_dir(family_dir)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn witnesses_round_trip_and_refuse_anything_else() {
        for w in [Witness::Unified(0), Witness::Unified(u64::MAX), Witness::Table(42), Witness::None] {
            assert_eq!(Witness::parse(&w.token()), Some(w));
        }
        assert_eq!(name(Witness::Table(7)), "detached.clearing-t7");
        assert_eq!(name(Witness::Unified(12)), "detached.clearing-u12");
        assert_eq!(name(Witness::None), "detached.clearing-none");
        for bad in ["", "t", "u", "t07", "t-1", "x5", "t1a", "None", "t18446744073709551616"] {
            assert_eq!(Witness::parse(bad), None, "{bad:?}");
        }
        assert_eq!(Witness::of(true, 9, Some(3)), Witness::Unified(9));
        assert_eq!(Witness::of(false, 9, Some(3)), Witness::Table(3));
        assert_eq!(Witness::of(false, 9, None), Witness::None);
    }

    fn part(dir: &Path, sub: &str) {
        std::fs::create_dir_all(dir.join(sub).join("p")).unwrap();
        std::fs::write(dir.join(sub).join("p").join("1.klog"), b"x").unwrap();
    }

    #[test]
    fn a_committed_journal_goes_and_an_uncommitted_one_comes_back() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let restored = |dir: &Path| dir.join("detached").join("p").join("1.klog").exists();
        for (witness, id, table, committed) in [
            (Witness::Unified(5), 5, false, false),
            (Witness::Unified(5), 6, false, true),
            (Witness::Table(3), 1, true, false),
            (Witness::Table(3), 1, false, true),
            (Witness::None, 1, true, true),
        ] {
            let _ = std::fs::remove_dir_all(dir.join("detached"));
            part(dir, &name(witness));
            assert!(resolve(dir, id, |t| table && t == 3).unwrap());
            assert!(!dir.join(name(witness)).exists(), "{witness:?}");
            assert_eq!(restored(dir), !committed, "{witness:?}");
        }
        assert!(!resolve(dir, 1, |_| false).unwrap(), "nothing to resolve");
    }

    #[test]
    fn what_no_clear_leaves_is_corruption() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        part(dir, "detached.clearing-t07");
        assert_eq!(resolve(dir, 1, |_| true).unwrap_err().kind(), "corruption");
        std::fs::remove_dir_all(dir.join("detached.clearing-t07")).unwrap();
        part(dir, &name(Witness::Table(1)));
        part(dir, &name(Witness::Table(2)));
        assert_eq!(resolve(dir, 1, |_| true).unwrap_err().kind(), "corruption");
        std::fs::remove_dir_all(dir.join(name(Witness::Table(2)))).unwrap();
        part(dir, "detached");
        assert_eq!(resolve(dir, 1, |_| true).unwrap_err().kind(), "corruption");
        // Beside a live `detached` a committed journal still goes: nothing of
        // it is guessed at.
        assert!(resolve(dir, 1, |_| false).unwrap());
        assert!(dir.join("detached").exists());
    }

    #[test]
    fn begin_moves_detached_aside_and_undo_puts_it_back() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let w = Witness::Table(3);
        assert!(ClearJournal::begin(dir, w).unwrap().path.is_none());
        part(dir, "detached");
        let journal = ClearJournal::begin(dir, w).unwrap();
        assert!(dir.join(name(w)).join("p").exists() && !dir.join("detached").exists());
        journal.undo();
        assert!(dir.join("detached").join("p").exists() && !dir.join(name(w)).exists());
        ClearJournal::begin(dir, w).unwrap().finish();
        assert!(!dir.join("detached").exists() && !dir.join(name(w)).exists());
    }
}
