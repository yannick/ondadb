//! How an SSTable reader fetches the table's open-time metadata (footer, aux
//! block, Bloom filter, index) — the "open a table in one read" request
//! (`docs/requests/2026-12-08-table-open-in-one-read.md`).
//!
//! Over an object store each request is a round trip, and the open used to be
//! a chain of them: a `HEAD` for the size, the footer, then aux, Bloom and the
//! index one after another, each waiting for the last. Three things shorten it:
//!
//! - **a sized open** ([`TableOpenOptions::size`], from the catalog's
//!   `klog_size`): the backend is told the size and asks for none
//!   ([`Storage::open_read_sized`](crate::storage::Storage::open_read_sized));
//! - **a speculative tail read** ([`TableOpenOptions::tail_bytes`]): the first
//!   request is the last `min(size, max(FOOTER_SIZE, hint))` bytes, and every
//!   open-time block inside it is decoded from that buffer. A writer puts all
//!   of them after the last data block, so the metadata region is one range
//!   ending at EOF; what the buffer missed is fetched in **one** further range
//!   (a B+tree index: at most one per tree level);
//! - **a learned hint** ([`TableOpenHint`]): per column family, the largest
//!   metadata region of the last few opens, so the second table of a family
//!   opens in one request even when the first needed two, and a family whose
//!   metadata is small stops reading the whole configured hint. Read-only
//!   databases leasing one [`ReadResources`](crate::read_resources::ReadResources)
//!   share it by family name.
//!
//! A hint of 0 is the previous open exactly: a footer-only read, then one read
//! per block. Nothing on disk changes, and every block is decoded by the same
//! function with the same CRC check whether its bytes came from the buffer or
//! from its own read.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

/// Default [`Options::table_open_tail_bytes`](crate::Options::table_open_tail_bytes):
/// 16 KiB, applied to tables on an object-store tier only.
pub const DEFAULT_TABLE_OPEN_TAIL_BYTES: usize = 16 << 10;

/// The most a learned hint raises the configured one to. A configured hint
/// larger than this is used as configured.
pub const MAX_LEARNED_TAIL_BYTES: usize = 1 << 20;

/// The least a learned hint asks for: below it a request costs the same round
/// trip, and the slack absorbs a next table a little larger than any recent
/// one.
pub const MIN_LEARNED_TAIL_BYTES: usize = 1 << 10;

/// How many recent opens a [`TableOpenHint`] remembers.
const HINT_WINDOW: usize = 8;

/// How many opens a [`TableOpenHint`] must have seen before it asks for less
/// than the configured hint, so one small outlier does not shrink the next
/// open's read. Asking for more takes one.
const HINT_MIN_SHRINK: usize = 2;

/// What one reader open cost (R6). Kept on the reader
/// ([`Reader::open_stats`](crate::sst::Reader::open_stats)), added to the
/// thread's [`PerfContext`](crate::PerfContext) and to the database's
/// [`DbStats`](crate::DbStats).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableOpenStats {
    /// Requests the open issued, including the size request when there was one
    /// (a stat or `HEAD`; none for a sized open).
    pub requests: u64,
    /// Bytes the open read.
    pub bytes: u64,
    /// Bytes of the tail buffer no open-time block used.
    pub overread_bytes: u64,
    /// `size - lowest open-time block offset`: the table's metadata region,
    /// footer included. What the learned hint is made of.
    pub metadata_region: u64,
}

/// Database-wide sums of [`TableOpenStats`], reported in
/// [`DbStats`](crate::DbStats).
#[derive(Debug, Default)]
pub struct TableOpenCounters {
    requests: AtomicU64,
    bytes: AtomicU64,
    overread_bytes: AtomicU64,
}

impl TableOpenCounters {
    pub(crate) fn add(&self, s: &TableOpenStats) {
        self.requests.fetch_add(s.requests, Ordering::Relaxed);
        self.bytes.fetch_add(s.bytes, Ordering::Relaxed);
        self.overread_bytes
            .fetch_add(s.overread_bytes, Ordering::Relaxed);
    }

    /// `(requests, bytes, overread_bytes)` summed over every open so far.
    pub fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.requests.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
            self.overread_bytes.load(Ordering::Relaxed),
        )
    }
}

/// A column family's learned tail hint (R4): the metadata regions of its last
/// [`HINT_WINDOW`] opens. Tables of one family share a writer configuration,
/// so their regions are similar; the next open asks for 1.25 × the largest
/// recent region — more than the configured hint when the family's metadata
/// is larger, less when it is smaller (see [`effective`](Self::effective)).
///
/// Lock-free: a slot per recent open and a cursor. Two opens racing on the
/// cursor may land in one slot, which loses one sample — a hint, not a fact.
#[derive(Debug, Default)]
pub struct TableOpenHint {
    recent: [AtomicU64; HINT_WINDOW],
    next: AtomicUsize,
}

impl TableOpenHint {
    pub fn new() -> TableOpenHint {
        TableOpenHint::default()
    }

    /// Remember one open's metadata region.
    pub fn record(&self, region: u64) {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % HINT_WINDOW;
        self.recent[i].store(region, Ordering::Relaxed);
    }

    /// The tail to ask for given the configured hint: 0 when it is 0 (the
    /// learned hint never turns the tail read on), and `configured` before any
    /// open was recorded. Otherwise `learned = ceil(1.25 × largest recent region)`,
    /// at least [`MIN_LEARNED_TAIL_BYTES`] and at most
    /// `max(MAX_LEARNED_TAIL_BYTES, configured)` — an explicitly large hint is a
    /// ceiling learning may grow to, never one it is held under. With fewer
    /// than [`HINT_MIN_SHRINK`] recorded opens it is never below `configured`.
    pub fn effective(&self, configured: usize) -> usize {
        if configured == 0 {
            return 0;
        }
        let seen = self.next.load(Ordering::Relaxed);
        if seen == 0 {
            return configured;
        }
        let max = self
            .recent
            .iter()
            .map(|a| a.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0);
        let learned = max.saturating_add(max.div_ceil(4));
        let ceiling = MAX_LEARNED_TAIL_BYTES.max(configured) as u64;
        let learned = learned.clamp(MIN_LEARNED_TAIL_BYTES as u64, ceiling) as usize;
        if seen < HINT_MIN_SHRINK {
            return learned.max(configured);
        }
        learned
    }
}

/// How one reader open fetches its metadata. `Default` is the open as it was
/// before this existed: no recorded size, no tail read.
#[derive(Debug, Clone, Default)]
pub struct TableOpenOptions {
    /// The klog's size as the catalog records it. `Some` opens the handle
    /// sized, so a backend that would ask for the size (S3: a `HEAD`) does
    /// not. `None`, or `Some(0)`, asks.
    pub size: Option<u64>,
    /// The configured tail hint in bytes; 0 = footer-only read, then one read
    /// per open-time block. Ignored for a 0.9 table, whose layout this does
    /// not rely on.
    pub tail_bytes: usize,
    /// The family's learned hint, consulted before the open and fed after it.
    pub hint: Option<Arc<TableOpenHint>>,
    /// Database-wide sums to add this open's cost to.
    pub counters: Option<Arc<TableOpenCounters>>,
}

impl TableOpenOptions {
    /// The tail this open asks for.
    pub(crate) fn effective_tail(&self) -> usize {
        match &self.hint {
            Some(h) => h.effective(self.tail_bytes),
            None => self.tail_bytes,
        }
    }
}

/// A column family's open policy, carried by every table reference it hands
/// the table cache: the configured hint, its learned hint, and the database's
/// counters.
#[derive(Debug)]
pub(crate) struct TableOpenPolicy {
    pub tail_bytes: usize,
    pub hint: Arc<TableOpenHint>,
    pub counters: Arc<TableOpenCounters>,
}

impl TableOpenPolicy {
    /// The options for opening a table of `size` bytes on `storage`. The tail
    /// read is for object stores only: a local `pread` costs nothing worth
    /// saving, so a local table — and the mmap path — opens exactly as before.
    pub(crate) fn options_for(
        &self,
        storage: &dyn crate::storage::Storage,
        size: u64,
    ) -> TableOpenOptions {
        TableOpenOptions {
            size: (size > 0).then_some(size),
            tail_bytes: if storage.is_object_store() {
                self.tail_bytes
            } else {
                0
            },
            hint: Some(self.hint.clone()),
            counters: Some(self.counters.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn learned_hint_is_bounded_and_never_turns_the_tail_on() {
        let h = TableOpenHint::new();
        assert_eq!(h.effective(0), 0);
        assert_eq!(h.effective(4096), 4096);
        h.record(10_000);
        assert_eq!(h.effective(0), 0, "hint 0 stays today's open");
        assert_eq!(h.effective(4096), 12_500, "one open grows the hint");
        assert_eq!(h.effective(20_000), 20_000, "one open does not shrink it");
        h.record(100 << 20);
        assert_eq!(h.effective(4096), MAX_LEARNED_TAIL_BYTES);
        assert_eq!(
            h.effective(4 << 20),
            4 << 20,
            "a configured hint above the cap is the cap"
        );
        // The window forgets: eight small opens push the large one out, and
        // with two or more opens seen the hint goes below the configured one,
        // down to the floor.
        for _ in 0..HINT_WINDOW {
            h.record(2000);
        }
        assert_eq!(h.effective(16 << 10), 2500);
        assert_eq!(
            h.effective(4 << 20),
            2500,
            "a large hint does not hold a small family up"
        );
        for _ in 0..HINT_WINDOW {
            h.record(100);
        }
        assert_eq!(h.effective(16 << 10), MIN_LEARNED_TAIL_BYTES);
    }
}
