//! The clear's journal for a family's detached parts (yolodb-format
//! `spec/semantics.md` § Clearing a family).
//!
//! A clear removes the family's detached parts, as a drop does, but only
//! once its catalog change is durable — and a crash between the two used to
//! leave `detached/` behind the cleared family, attachable again, and in the
//! way of the next detach of the same partition (a complete `detached/<p>` is
//! never overwritten). So the clear moves `detached` aside first:
//!
//! 1. it picks the family's new unified id, which differs from the old one in
//!    both layouts (`DbInner::choose_unified_id`);
//! 2. renames `detached` to `detached.clearing-<new id>` (16 lowercase hex
//!    digits) and fsyncs the family directory;
//! 3. makes its catalog change durable — the edit (or the snapshot) records
//!    the new id, through `SetCfUnifiedId` or, for the derived id, by its
//!    absence;
//! 4. removes the journal and fsyncs the directory.
//!
//! A read-write open resolves what a crash left (`resolve`): a journal whose
//! id is the family's effective unified id belongs to a clear that
//! committed, and goes; any other id belongs to one that did not, and is
//! renamed back to `detached`. Either way the family is either cleared with
//! its parts gone or untouched with its parts intact. wavesdb writes and
//! resolves the same name by the same rule, so either engine finishes the
//! other's clear.

use std::path::{Path, PathBuf};

use crate::error::{OndaError, Result};

/// The prefix of a journal directory's name.
pub(crate) const PREFIX: &str = "detached.clearing-";

/// The journal's name for a clear that gives its family the unified id `id`.
pub(crate) fn name(id: u64) -> String {
    format!("{PREFIX}{id:016x}")
}

/// The id a journal's name carries, or `None` for a name that is not one.
fn parse(name: &str) -> Option<u64> {
    let hex = name.strip_prefix(PREFIX)?;
    if hex.len() != 16 || !hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

/// A clear's `detached` directory, moved aside until its catalog change is
/// durable. `path` is `None` when the family had no detached parts.
pub(crate) struct ClearJournal {
    family_dir: PathBuf,
    path: Option<PathBuf>,
}

impl ClearJournal {
    /// Step 2: move `<family_dir>/detached` to the journal for `new_id`,
    /// durably. Nothing is moved when there is no `detached`.
    pub(crate) fn begin(family_dir: &Path, new_id: u64) -> Result<ClearJournal> {
        let detached = family_dir.join("detached");
        let path = match std::fs::symlink_metadata(&detached) {
            Ok(meta) if meta.is_dir() => {
                let journal = family_dir.join(name(new_id));
                std::fs::rename(&detached, &journal)?;
                crate::util::sync_dir(family_dir)?;
                Some(journal)
            }
            Ok(_) => {
                return Err(OndaError::Corruption(format!(
                    "{} exists and is not a directory",
                    detached.display()
                )))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        Ok(ClearJournal {
            family_dir: family_dir.to_path_buf(),
            path,
        })
    }

    /// The clear failed before its catalog change: put `detached` back. If
    /// that fails too, the next read-write open does it (the family kept its
    /// old id), so the error is only logged.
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

/// What a read-write open does with the journals in `family_dir`, a
/// family whose effective unified id is `id`: remove the one a committed
/// clear left (its name carries `id`), rename any other back to `detached`
/// (its clear never reached the catalog). Returns how many it resolved.
///
/// Only one clear of a family runs at a time and a family being cleared
/// takes no detach, so at most one journal exists and `detached` does not
/// exist beside an uncommitted one. Should either happen anyway, the journal
/// is left where it is, with a warning, rather than guessed about.
pub(crate) fn resolve(family_dir: &Path, id: u64) -> Result<usize> {
    let entries = match std::fs::read_dir(family_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let mut resolved = 0;
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str().filter(|n| n.starts_with(PREFIX)) else {
            continue;
        };
        let path = entry.path();
        match parse(name) {
            Some(token) if token == id => {
                std::fs::remove_dir_all(&path)?;
                crate::util::sync_dir(family_dir)?;
                resolved += 1;
            }
            Some(_) => {
                let detached = family_dir.join("detached");
                if detached.exists() {
                    crate::util::log_warn(&format!(
                        "{}: a clear that never committed left its journal beside a live \
                         `detached`; leaving both",
                        path.display()
                    ));
                    continue;
                }
                std::fs::rename(&path, &detached)?;
                crate::util::sync_dir(family_dir)?;
                resolved += 1;
            }
            None => crate::util::log_warn(&format!(
                "{}: not a clear journal this binary can read; leaving it",
                path.display()
            )),
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_and_refuse_anything_else() {
        for id in [0u64, 1, 0xdead_beef, u64::MAX] {
            assert_eq!(parse(&name(id)), Some(id));
        }
        assert_eq!(name(0xab), "detached.clearing-00000000000000ab");
        for bad in [
            "detached.clearing-",
            "detached.clearing-ab",
            "detached.clearing-00000000000000AB",
            "detached.clearing-00000000000000abc",
            "detached.clearing-0x000000000000ab",
            "detached",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }

    fn part(dir: &Path, sub: &str) {
        std::fs::create_dir_all(dir.join(sub).join("p")).unwrap();
        std::fs::write(dir.join(sub).join("p").join("1.klog"), b"x").unwrap();
    }

    #[test]
    fn a_committed_journal_goes_and_an_uncommitted_one_comes_back() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        part(dir, &name(7));
        assert_eq!(resolve(dir, 7).unwrap(), 1);
        assert!(!dir.join(name(7)).exists() && !dir.join("detached").exists());

        part(dir, &name(7));
        assert_eq!(resolve(dir, 9).unwrap(), 1);
        assert!(!dir.join(name(7)).exists());
        assert!(dir.join("detached").join("p").join("1.klog").exists());

        // Beside a live `detached` an uncommitted journal is left alone.
        part(dir, &name(8));
        assert_eq!(resolve(dir, 9).unwrap(), 0);
        assert!(dir.join(name(8)).exists());
    }

    #[test]
    fn begin_moves_detached_aside_and_undo_puts_it_back() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        assert!(ClearJournal::begin(dir, 3).unwrap().path.is_none());
        part(dir, "detached");
        let journal = ClearJournal::begin(dir, 3).unwrap();
        assert!(dir.join(name(3)).join("p").exists() && !dir.join("detached").exists());
        journal.undo();
        assert!(dir.join("detached").join("p").exists() && !dir.join(name(3)).exists());
        ClearJournal::begin(dir, 3).unwrap().finish();
        assert!(!dir.join("detached").exists() && !dir.join(name(3)).exists());
    }
}
