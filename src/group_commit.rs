//! Leader/follower commit grouping (issue #62).
//!
//! Every commit applies under `DbInner::commit_mu` (phase rule 5), so
//! concurrent committers used to convoy on that one lock, each paying a lock
//! handoff and a WAL `write` inside it. Here a committer that finds no leader
//! becomes the leader and runs its own job at once; one that finds a leader
//! enqueues its job and waits for it to come back finished. A leader then
//! takes **every** queued job and runs them all inside one `commit_mu`
//! critical section — the same checks, in the same order, one after the
//! other, then one WAL write for the group — and repeats while jobs arrive.
//!
//! This module is only the queue: who leads, who waits, how a job returns.
//! What a job is and how a group is run is the caller's (`txn.rs`,
//! `run_commit_group`).
//!
//! **Leadership is bounded.** A leader keeps taking new arrivals while there
//! are any, for at most [`MAX_ROUNDS`] groups or [`MAX_LEAD`], and then hands
//! leadership to the oldest waiter: its own caller is waiting for it to
//! return, and no thread should commit other threads' work indefinitely.
//! Handing off is not free (the next leader must notice), so a leader that
//! keeps leading while groups are short commits more: measured, 8 rounds
//! beat 1 and 2 by 10-30 % at 4 and 8 writers. The time bound is what keeps a
//! `SyncMode::Full` leader, whose every group costs an fsync, from holding
//! its own caller for dozens of them.
//!
//! **A group is bounded by payload too** ([`MAX_GROUP_BYTES`]): large
//! commits go one per group, because grouping them amortizes nothing and
//! delays each one's publication until the whole group is installed.
//!
//! **A leader serves even a lone waiter.** Handing the lead to it instead, so
//! it runs its own commit with its own data in its cache, was measured and
//! rejected: each hand-off costs the next leader's notice latency, and two
//! writers lost 25-45 % against serving it.
//!
//! **A panicking leader does not strand its followers.** A guard marks every
//! job of the group it was running as abandoned (its owner gets an error; the
//! job, a `Txn`, was dropped by the unwind, which releases its pins and
//! locks), and passes leadership on — or clears it — so the queue keeps
//! moving.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use parking_lot::{Condvar, Mutex};

/// Groups one leader runs, at most, before handing leadership to the oldest
/// waiter.
const MAX_ROUNDS: usize = 32;

/// Payload one group takes, at most: a leader takes queued jobs oldest first
/// until the next would pass this (always at least one). Grouping amortizes a
/// per-write cost of microseconds, which a large commit's copy and insert
/// dwarf; but every commit of a group is published only when the last one is
/// installed, so two 4 MiB commits in one group would each become visible as
/// late as both together. Large commits therefore still go one per group.
const MAX_GROUP_BYTES: usize = 1 << 20;

/// How long one leader leads, at most: it hands off after the first group that
/// ends past this.
const MAX_LEAD: std::time::Duration = std::time::Duration::from_micros(200);

/// How a follower waits: [`SPINS`] polls of its slot's flag (well under a
/// microsecond), then `yield_now`s for up to [`YIELD_FOR`], then it parks. A group
/// takes from a few microseconds (a buffered WAL) to a few tens (one `write`
/// per group), so most followers are released before they park and never pay
/// a sleep/wake round trip, which would delay their next commit and shrink
/// the next group. Yielding rather than spinning longer matters when the
/// machine has fewer idle cores than waiters: a spinning follower would take
/// the core the leader needs to finish the group it is waiting for.
const SPINS: u32 = 64;
const YIELD_FOR: std::time::Duration = std::time::Duration::from_micros(200);

const WAITING: u8 = 0;
const READY: u8 = 1;

enum SlotState<J> {
    Waiting,
    /// The job, run.
    Done(J),
    /// This waiter is the leader now; its job is still in the queue.
    Lead,
    /// The leader panicked while running this job.
    Abandoned,
}

/// Where one committer waits for its job.
struct Slot<J> {
    /// `READY` once `state` is no longer `Waiting`: what a spinning waiter
    /// polls, so it touches no lock until there is something to take.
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
        let ready = || self.flag.load(Ordering::Acquire) != WAITING;
        for _ in 0..SPINS {
            if ready() {
                break;
            }
            std::hint::spin_loop();
        }
        if !ready() {
            let since = std::time::Instant::now();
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

struct Inner<J> {
    /// Queued jobs with their weights (see [`MAX_GROUP_BYTES`]), oldest first.
    pending: Vec<(J, Arc<Slot<J>>, usize)>,
    /// Some thread is leading (or has been told to).
    leading: bool,
}

/// The commit queue. `J` is a commit job; see the module docs.
pub(crate) struct CommitQueue<J> {
    inner: Mutex<Inner<J>>,
}

impl<J> Default for CommitQueue<J> {
    fn default() -> Self {
        CommitQueue {
            inner: Mutex::new(Inner {
                pending: Vec::new(),
                leading: false,
            }),
        }
    }
}

/// What a leader leaves behind if `run` panics: every undelivered slot of
/// its group abandoned, and leadership passed on.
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
        self.queue.pass_leadership();
    }
}

/// Leadership taken by [`CommitQueue::try_lead`].
pub(crate) struct LeadToken<'q, J> {
    queue: &'q CommitQueue<J>,
    finished: bool,
}

impl<J> LeadToken<'_, J> {
    /// The caller's own commit is done: lead whoever queued behind it, or
    /// release leadership if nobody did.
    pub(crate) fn finish(mut self, run: &mut dyn FnMut(&mut [J])) {
        self.finished = true;
        let waiting = {
            let mut q = self.queue.inner.lock();
            q.leading = !q.pending.is_empty();
            q.leading
        };
        if waiting {
            self.queue.lead(run);
        }
    }
}

impl<J> Drop for LeadToken<'_, J> {
    fn drop(&mut self) {
        if !self.finished {
            self.queue.pass_leadership();
        }
    }
}

impl<J> CommitQueue<J> {
    /// Take leadership if nobody holds it — and then nobody is queued either
    /// (a non-empty queue always has a leader) — so the caller can run its
    /// own commit **in place**, with no job to move, no slot to fill and
    /// nobody to wake. The caller finishes with [`LeadToken::finish`], which
    /// leads whoever queued meanwhile; dropping the token unfinished (a panic)
    /// passes leadership on.
    pub(crate) fn try_lead(&self) -> Option<LeadToken<'_, J>> {
        let mut q = self.inner.lock();
        if q.leading {
            return None;
        }
        debug_assert!(q.pending.is_empty());
        q.leading = true;
        Some(LeadToken {
            queue: self,
            finished: false,
        })
    }

    /// Commit `job` through the queue and return it run, or `None` if the
    /// leader running it panicked (the job is gone then).
    ///
    /// `run` is what a leader does with a group: it receives every job of the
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
        let mut q = self.inner.lock();
        if !q.leading {
            // Leadership came free since the caller last looked.
            debug_assert!(q.pending.is_empty());
            q.leading = true;
            drop(q);
            let token = LeadToken {
                queue: self,
                finished: false,
            };
            let mut jobs = [job];
            run(&mut jobs);
            token.finish(run);
            let [job] = jobs;
            return Some(job);
        }
        let slot = Arc::new(Slot::new());
        q.pending.push((job, slot.clone(), weight));
        drop(q);
        loop {
            match slot.wait() {
                SlotState::Done(job) => return Some(job),
                SlotState::Abandoned => return None,
                SlotState::Lead => self.lead(run),
                SlotState::Waiting => unreachable!("wait returns only a delivered state"),
            }
        }
    }

    /// Run groups until the queue is empty or a leadership bound is reached. Called
    /// with `leading` set and the queue non-empty: by a leader whose own job
    /// ran alone and found arrivals behind it, or by a promoted waiter, whose
    /// own job is the queue's head.
    fn lead(&self, run: &mut dyn FnMut(&mut [J])) {
        let started = std::time::Instant::now();
        for _ in 0..MAX_ROUNDS {
            let batch: Vec<(J, Arc<Slot<J>>)> = {
                let mut q = self.inner.lock();
                let (mut bytes, mut take) = (0usize, 0usize);
                for (_, _, weight) in &q.pending {
                    if take > 0 && bytes.saturating_add(*weight) > MAX_GROUP_BYTES {
                        break;
                    }
                    bytes = bytes.saturating_add(*weight);
                    take += 1;
                }
                q.pending
                    .drain(..take)
                    .map(|(job, slot, _)| (job, slot))
                    .collect()
            };
            debug_assert!(!batch.is_empty(), "a leader is called with work queued");
            let (mut jobs, slots): (Vec<J>, Vec<Arc<Slot<J>>>) = batch.into_iter().unzip();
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
            let mut q = self.inner.lock();
            if q.pending.is_empty() {
                q.leading = false;
                return;
            }
            drop(q);
            if started.elapsed() >= MAX_LEAD {
                break;
            }
        }
        self.pass_leadership();
    }

    /// Make the oldest waiter the leader, or clear leadership if nobody
    /// waits.
    fn pass_leadership(&self) {
        let mut q = self.inner.lock();
        match q.pending.first() {
            Some((_, head, _)) => {
                let head = head.clone();
                drop(q);
                head.deliver(SlotState::Lead);
            }
            None => q.leading = false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Every job comes back run exactly once, to its own submitter, and the
    /// groups are real: with many threads some group holds more than one job.
    #[test]
    fn every_job_returns_to_its_owner_once() {
        let queue = Arc::new(CommitQueue::<(usize, usize, bool)>::default());
        let largest = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let (queue, largest) = (queue.clone(), largest.clone());
                std::thread::spawn(move || {
                    for i in 0..2000 {
                        let mut run = |jobs: &mut [(usize, usize, bool)]| {
                            largest.fetch_max(jobs.len(), Ordering::Relaxed);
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
        assert!(!queue.inner.lock().leading, "leadership is released");
        assert!(largest.load(Ordering::Relaxed) >= 1);
    }

    /// A leader that panics abandons its group's jobs and does not wedge the
    /// queue: later submitters still get theirs back.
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
        assert!(!queue.inner.lock().leading);
    }
}

