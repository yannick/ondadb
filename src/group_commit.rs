//! Leader/follower commit grouping (issue #62).
//!
//! Every commit applies under `DbInner::commit_mu` (phase rule 5), so
//! concurrent committers used to convoy on that one lock, each paying a lock
//! handoff and a WAL `write` inside it. This module decides, per commit, how
//! it reaches the lock, and runs the queue when commits are grouped. What a
//! job is and what a group does with it is the caller's (`txn.rs`,
//! `run_commit_group`).
//!
//! **Adaptive entry** ([`CommitQueue::enter`]). A committer counts the
//! committers already inside. With at most one other, grouping buys nothing —
//! two writers never form a group, one always waits — and the commit takes
//! `commit_mu` itself, on the single-commit path. Measured: serving the other
//! writer's commit from a leader cost a third of two-writer throughput with a
//! WAL buffer, and queueing from the second writer instead of the third cost
//! ~45 %. With two or more others it queues.
//!
//! **The queue.** A grouped committer pushes its job and then tries to take
//! leadership with one compare-and-swap; if it gets it, it leads, else it
//! waits on its own slot. A leader takes queued jobs oldest first (up to
//! [`MAX_GROUP_BYTES`] of payload) and runs them as a group; it repeats while
//! jobs keep arriving, for at most [`MAX_ROUNDS`] groups or [`MAX_LEAD`], and
//! then hands leadership to the oldest waiter. Releasing leadership clears the
//! flag and then rechecks the queue (re-taking the lead if a job slipped in);
//! an enqueuer pushes and then tries the flag. With both done in sequentially
//! consistent order, a pushed job always ends up with a leader.
//!
//! **No parallel install.** Handing each commit back to its owner to insert
//! its own records, inside the leader's critical section, was built and
//! measured: 30-50 % slower at 4 and 8 writers in every configuration. The
//! leader has to wait for the slowest owner to notice, insert and report, and
//! that round trip costs far more than the ~0.3 µs insert it parallelizes.
//!
//! **Panics.** A leader that panics marks every job of its group abandoned
//! (its owner gets an error; the job, a `Txn`, was dropped by the unwind,
//! which releases its pins and locks) and passes leadership on, so the queue
//! keeps moving.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

/// Other committers inside from which a commit queues instead of taking
/// `commit_mu` itself.
const GROUP_AT: usize = 2;

/// Groups one leader runs, at most, before handing leadership to the oldest
/// waiter. A hand-off costs the next leader's notice latency, so a leader that
/// keeps leading while groups are short commits more: measured, 8 rounds beat
/// 1 and 2 by 10-30 % at 4 and 8 writers, and 32 was as good as 8 or better.
const MAX_ROUNDS: usize = 32;

/// How long one leader leads, at most: it hands off after the first group that
/// ends past this. Its own caller is waiting for it to return, and under
/// `SyncMode::Full` every group costs an fsync.
const MAX_LEAD: Duration = Duration::from_micros(200);

/// Payload one group takes, at most: a leader takes queued jobs oldest first
/// until the next would pass this (always at least one). Grouping amortizes a
/// per-write cost of microseconds, which a large commit's copy and insert
/// dwarf; but every commit of a group is published only when the last one is
/// installed, so two 4 MiB commits in one group would each become visible as
/// late as both together. Large commits therefore still go one per group.
const MAX_GROUP_BYTES: usize = 1 << 20;

/// How a follower waits for its slot: [`SPINS`] polls (well under a
/// microsecond), then `yield_now`s for up to [`YIELD_FOR`], then it parks. A
/// group takes from a few microseconds to a few tens, so most waits end before
/// the park and never pay a sleep/wake round trip; measured, a spin-then-park
/// wait parked more than half of all followers and cost a third of 8-writer
/// throughput. Yielding rather than spinning longer keeps a waiter from
/// taking the core the leader needs.
const SPINS: u32 = 64;
const YIELD_FOR: Duration = Duration::from_micros(200);

/// A value on a cache line of its own: the counters every committer touches
/// must not share a line with what the leader polls.
#[repr(align(128))]
struct Padded<T>(T);

/// How a commit reaches `commit_mu`; holds its place among the committers
/// inside until dropped.
pub(crate) struct Entry<'q> {
    active: &'q AtomicUsize,
    /// Queue the commit; `false` means take `commit_mu` directly.
    pub(crate) grouped: bool,
}

impl Drop for Entry<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

enum SlotState<J> {
    Waiting,
    Done(J),
    /// This waiter is the leader now; its job is still in the queue.
    Lead,
    /// The leader panicked while holding this job.
    Abandoned,
}

const WAITING: u8 = 0;
const READY: u8 = 1;

/// Where one committer waits for its job.
struct Slot<J> {
    /// `READY` once `state` is no longer `Waiting`: what a waiter polls, so it
    /// touches no lock until there is something to take.
    flag: AtomicU8,
    state: Mutex<SlotState<J>>,
    cond: Condvar,
}

impl<J> Slot<J> {
    fn new() -> Slot<J> {
        Slot {
            flag: AtomicU8::new(WAITING),
            state: Mutex::new(SlotState::Waiting),
            cond: Condvar::new(),
        }
    }

    /// Hand `state` to the waiter. Set under the slot's mutex, so a waiter
    /// that checked and is about to park cannot miss the wake.
    fn deliver(&self, state: SlotState<J>) {
        let mut g = self.state.lock();
        *g = state;
        self.flag.store(READY, Ordering::Release);
        drop(g);
        self.cond.notify_one();
    }

    fn wait(&self) -> SlotState<J> {
        let ready = || self.flag.load(Ordering::Acquire) == READY;
        'wait: {
            for _ in 0..SPINS {
                if ready() {
                    break 'wait;
                }
                std::hint::spin_loop();
            }
            let since = Instant::now();
            let mut yields = 0u32;
            while !ready() {
                std::thread::yield_now();
                yields += 1;
                if yields.is_multiple_of(16) && since.elapsed() >= YIELD_FOR {
                    break;
                }
            }
        }
        let mut g = self.state.lock();
        while matches!(*g, SlotState::Waiting) {
            self.cond.wait(&mut g);
        }
        self.flag.store(WAITING, Ordering::Relaxed);
        std::mem::replace(&mut *g, SlotState::Waiting)
    }
}

struct Pending<J> {
    job: J,
    slot: Arc<Slot<J>>,
    weight: usize,
}

/// The commit queue. `J` is a commit job; see the module docs.
pub(crate) struct CommitQueue<J> {
    pending: Mutex<Vec<Pending<J>>>,
    /// `pending.len()`, written under its mutex, read without it.
    pending_len: Padded<AtomicUsize>,
    leading: Padded<AtomicBool>,
    /// Committers between [`enter`](Self::enter) and the end of their commit.
    active: Padded<AtomicUsize>,
}

impl<J> Default for CommitQueue<J> {
    fn default() -> Self {
        CommitQueue {
            pending: Mutex::new(Vec::new()),
            pending_len: Padded(AtomicUsize::new(0)),
            leading: Padded(AtomicBool::new(false)),
            active: Padded(AtomicUsize::new(0)),
        }
    }
}

/// What a leader leaves behind if its runner panics: every slot of its group
/// abandoned, and leadership passed on.
struct LeaderGuard<'q, J> {
    queue: &'q CommitQueue<J>,
    slots: Vec<Arc<Slot<J>>>,
    armed: bool,
}

impl<J> Drop for LeaderGuard<'_, J> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        for slot in &self.slots {
            slot.deliver(SlotState::Abandoned);
        }
        self.queue.pass_leadership_or_release();
    }
}

impl<J> CommitQueue<J> {
    /// Decide how the next commit reaches `commit_mu`; see the module docs.
    pub(crate) fn enter(&self) -> Entry<'_> {
        let others = self.active.0.fetch_add(1, Ordering::Relaxed);
        Entry {
            active: &self.active.0,
            grouped: others >= GROUP_AT || self.leading.0.load(Ordering::Relaxed),
        }
    }

    /// Queue `job` and return it run, or `None` if the leader running it
    /// panicked (the job is gone then).
    ///
    /// `run` is what a leader does with a group: it gets every job of the
    /// group in arrival order and must leave each one finished in place. It
    /// runs on whichever thread leads, which is why `J: Send`.
    pub(crate) fn submit(
        &self,
        job: J,
        weight: usize,
        run: &mut dyn FnMut(&mut [J]),
    ) -> Option<J>
    where
        J: Send,
    {
        let slot = Arc::new(Slot::new());
        {
            let mut p = self.pending.lock();
            p.push(Pending {
                job,
                slot: slot.clone(),
                weight,
            });
            self.pending_len.0.store(p.len(), Ordering::SeqCst);
        }
        if self.try_take_lead() {
            self.lead(run);
        }
        loop {
            match slot.wait() {
                SlotState::Done(job) => return Some(job),
                SlotState::Abandoned => return None,
                SlotState::Lead => self.lead(run),
                SlotState::Waiting => unreachable!("wait returns only a delivered state"),
            }
        }
    }

    fn try_take_lead(&self) -> bool {
        self.leading
            .0
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Lead until the queue is empty or a leadership bound is reached.
    fn lead(&self, run: &mut dyn FnMut(&mut [J])) {
        loop {
            let started = Instant::now();
            let mut rounds = 0;
            loop {
                let (mut jobs, slots) = self.take_batch();
                if jobs.is_empty() {
                    break;
                }
                let mut guard = LeaderGuard {
                    queue: self,
                    slots,
                    armed: true,
                };
                run(&mut jobs);
                guard.armed = false;
                for (job, slot) in jobs.into_iter().zip(&guard.slots) {
                    slot.deliver(SlotState::Done(job));
                }
                rounds += 1;
                if self.pending_len.0.load(Ordering::SeqCst) == 0 {
                    break;
                }
                if rounds >= MAX_ROUNDS || started.elapsed() >= MAX_LEAD {
                    if self.promote_head() {
                        return;
                    }
                    break;
                }
            }
            // Release, then recheck: a job pushed after the leader's last
            // look either sees the flag clear and leads itself, or is seen
            // here.
            self.leading.0.store(false, Ordering::SeqCst);
            if self.pending_len.0.load(Ordering::SeqCst) == 0 || !self.try_take_lead() {
                return;
            }
        }
    }

    /// The oldest jobs, up to [`MAX_GROUP_BYTES`] of payload (at least one),
    /// with their slots.
    fn take_batch(&self) -> (Vec<J>, Vec<Arc<Slot<J>>>) {
        let mut p = self.pending.lock();
        let (mut bytes, mut take) = (0usize, 0usize);
        for pending in p.iter() {
            if take > 0 && bytes.saturating_add(pending.weight) > MAX_GROUP_BYTES {
                break;
            }
            bytes = bytes.saturating_add(pending.weight);
            take += 1;
        }
        let mut jobs = Vec::with_capacity(take);
        let mut slots = Vec::with_capacity(take);
        for pending in p.drain(..take) {
            jobs.push(pending.job);
            slots.push(pending.slot);
        }
        self.pending_len.0.store(p.len(), Ordering::SeqCst);
        (jobs, slots)
    }

    /// Make the oldest waiter the leader (leadership stays taken); `false` if
    /// nobody waits.
    fn promote_head(&self) -> bool {
        let head = self.pending.lock().first().map(|p| p.slot.clone());
        match head {
            Some(head) => {
                head.deliver(SlotState::Lead);
                true
            }
            None => false,
        }
    }

    fn pass_leadership_or_release(&self) {
        if self.promote_head() {
            return;
        }
        self.leading.0.store(false, Ordering::SeqCst);
        if self.pending_len.0.load(Ordering::SeqCst) != 0
            && self.try_take_lead()
            && !self.promote_head()
        {
            self.leading.0.store(false, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every job comes back run exactly once, to its own submitter, and
    /// leadership ends released.
    #[test]
    fn every_job_returns_to_its_owner_once() {
        let queue = Arc::new(CommitQueue::<(usize, usize, bool)>::default());
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let queue = queue.clone();
                std::thread::spawn(move || {
                    for i in 0..2000 {
                        let mut run = |jobs: &mut [(usize, usize, bool)]| {
                            for job in jobs.iter_mut() {
                                assert!(!job.2, "a job is run once");
                                job.2 = true;
                            }
                        };
                        let job = queue.submit((t, i, false), 1, &mut run).unwrap();
                        assert_eq!(job, (t, i, true));
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(!queue.leading.0.load(Ordering::SeqCst), "leadership is released");
        assert_eq!(queue.pending_len.0.load(Ordering::SeqCst), 0);
    }

    /// A leader that panics abandons its group and does not wedge the queue:
    /// later submitters still get theirs back.
    #[test]
    fn a_panicking_leader_does_not_wedge_the_queue() {
        let queue = CommitQueue::<u32>::default();
        let mut boom = |_: &mut [u32]| panic!("leader failure");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            queue.submit(1, 1, &mut boom)
        }));
        assert!(result.is_err(), "the leader's own call unwinds");
        let mut ok = |jobs: &mut [u32]| jobs.iter_mut().for_each(|j| *j += 1);
        assert_eq!(queue.submit(7, 1, &mut ok), Some(8));
        assert!(!queue.leading.0.load(Ordering::SeqCst));
    }

    /// One or two committers inside take the lock themselves; a third queues.
    #[test]
    fn entry_queues_from_the_third_committer() {
        let queue = CommitQueue::<u32>::default();
        let first = queue.enter();
        let second = queue.enter();
        let third = queue.enter();
        assert!(!first.grouped && !second.grouped && third.grouped);
        drop((first, second, third));
        assert!(!queue.enter().grouped);
    }

    /// A group takes at most `MAX_GROUP_BYTES` of payload, but always one job.
    #[test]
    fn a_group_is_bounded_by_payload() {
        let queue = CommitQueue::<u32>::default();
        for weight in [MAX_GROUP_BYTES, 1, 1, MAX_GROUP_BYTES / 2, MAX_GROUP_BYTES] {
            queue.pending.lock().push(Pending {
                job: 0,
                slot: Arc::new(Slot::new()),
                weight,
            });
        }
        assert_eq!(queue.take_batch().0.len(), 1, "a full-size job alone");
        assert_eq!(queue.take_batch().0.len(), 3, "small jobs together");
        assert_eq!(queue.take_batch().0.len(), 1, "a full-size job alone again");
        assert!(queue.take_batch().0.is_empty());
    }
}
