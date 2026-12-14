//! Single-threaded, cooperative executor with a virtual clock
//! (CLAUDE.md §6.1).
//!
//! - Tasks are futures tagged with the simulated process they belong to.
//!   Killing a process drops all its futures: that is a crash.
//! - Among the tasks that are ready, the next one to poll is chosen by the
//!   seeded `Rng`, so one seed is one interleaving.
//! - Time is virtual. It advances only when no unpaused task is ready, and
//!   then jumps straight to the next timer (or the driver's next event).
//! - Wakers are real: a task blocked on anything other than a timer (a
//!   group commit, say) is polled again only when woken.
//!
//! Tasks switch only at an `.await`, so a race whose window contains no
//! `.await` can't happen here under any seed (CLAUDE.md §6.1).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use cirrus_runtime::{BoxFuture, Rng, SeededRng, Sleep, Spawner};

/// A simulated process. Every task belongs to exactly one.
pub type ProcId = u32;

type TaskFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Task {
    proc: ProcId,
    fut: TaskFuture,
}

#[derive(Default)]
struct Shared {
    /// True (simulation) time in nanoseconds.
    now: u64,
    /// Timers by (deadline, sequence): the sequence keeps registration
    /// order among timers with the same deadline.
    timers: BTreeMap<(u64, u64), Waker>,
    timer_seq: u64,
    /// Tasks woken since they were last polled.
    ready: BTreeSet<u64>,
    /// Tasks spawned from inside a running task, not yet adopted.
    spawned: Vec<(u64, ProcId, TaskFuture)>,
    next_task: u64,
    /// Processes whose tasks are not polled (a long pause).
    paused: BTreeSet<ProcId>,
}

/// The shared core: time, timers, readiness. Cloned into every sleep and
/// waker.
#[derive(Clone, Default)]
pub struct Core(Arc<Mutex<Shared>>);

impl Core {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// True simulation time, nanoseconds since the start.
    pub fn now(&self) -> u64 {
        self.lock().now
    }

    /// A `Sleep` on the virtual clock.
    pub fn sleeper(&self) -> Arc<dyn Sleep> {
        Arc::new(SimSleep(self.clone()))
    }

    /// A `Spawner` whose tasks belong to `proc`.
    pub fn spawner(&self, proc: ProcId) -> Arc<dyn Spawner> {
        Arc::new(ProcSpawner {
            core: self.clone(),
            proc,
        })
    }

    fn spawn_inner(&self, proc: ProcId, fut: TaskFuture) -> u64 {
        let mut s = self.lock();
        let id = s.next_task;
        s.next_task += 1;
        s.spawned.push((id, proc, fut));
        s.ready.insert(id);
        id
    }
}

struct TaskWaker {
    id: u64,
    core: Core,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.core.lock().ready.insert(self.id);
    }
}

/// Virtual-clock sleep: ready once true time reaches the deadline.
struct SimSleep(Core);

impl Sleep for SimSleep {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let core = self.0.clone();
        let mut deadline = None;
        Box::pin(std::future::poll_fn(move |cx| {
            let mut s = core.lock();
            let d = *deadline.get_or_insert_with(|| {
                s.now
                    .saturating_add(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
            });
            if s.now >= d {
                return Poll::Ready(());
            }
            let seq = s.timer_seq;
            s.timer_seq += 1;
            s.timers.insert((d, seq), cx.waker().clone());
            Poll::Pending
        }))
    }
}

struct ProcSpawner {
    core: Core,
    proc: ProcId,
}

impl Spawner for ProcSpawner {
    fn spawn(&self, _name: &'static str, task: BoxFuture<'static, ()>) {
        self.core.spawn_inner(self.proc, task);
    }
}

/// What [`Executor::step`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    /// Polled one task.
    Polled,
    /// Nothing was ready; time advanced to the given instant.
    Advanced(u64),
    /// Nothing is ready and no timer is pending before `limit`.
    Idle,
}

pub struct Executor {
    core: Core,
    tasks: BTreeMap<u64, Task>,
    rng: SeededRng,
}

impl Executor {
    pub fn new(seed: u64) -> Self {
        Executor {
            core: Core::default(),
            tasks: BTreeMap::new(),
            rng: SeededRng::new(seed),
        }
    }

    pub fn core(&self) -> &Core {
        &self.core
    }

    pub fn spawn(&mut self, proc: ProcId, fut: impl Future<Output = ()> + Send + 'static) {
        self.core.spawn_inner(proc, Box::pin(fut));
        self.adopt();
    }

    fn adopt(&mut self) {
        let spawned = std::mem::take(&mut self.core.lock().spawned);
        for (id, proc, fut) in spawned {
            self.tasks.insert(id, Task { proc, fut });
        }
    }

    /// Crash: drops every task of `proc` (and with them, the process's
    /// in-memory state they own).
    /// Kills every process whose id satisfies `pred`.
    pub fn kill_where(&mut self, pred: impl Fn(ProcId) -> bool) {
        self.adopt();
        let procs: BTreeSet<ProcId> = self
            .tasks
            .values()
            .map(|t| t.proc)
            .filter(|p| pred(*p))
            .collect();
        for p in procs {
            self.kill(p);
        }
    }

    pub fn kill(&mut self, proc: ProcId) {
        self.adopt();
        let dead: Vec<u64> = self
            .tasks
            .iter()
            .filter(|(_, t)| t.proc == proc)
            .map(|(id, _)| *id)
            .collect();
        // Drop outside the core lock: dropping a future may wake others.
        let mut dropped = Vec::new();
        for id in dead {
            if let Some(t) = self.tasks.remove(&id) {
                dropped.push(t);
            }
        }
        drop(dropped);
        self.core.lock().paused.remove(&proc);
    }

    pub fn pause(&mut self, proc: ProcId) {
        self.core.lock().paused.insert(proc);
    }

    pub fn resume(&mut self, proc: ProcId) {
        self.core.lock().paused.remove(&proc);
    }

    pub fn has_tasks(&self, proc: ProcId) -> bool {
        self.tasks.values().any(|t| t.proc == proc)
    }

    /// Polls one ready task (chosen by the seeded `Rng`), or, if none is
    /// ready, advances time to the earliest of the next timer and `limit`.
    pub fn step(&mut self, limit: u64) -> Step {
        self.adopt();
        let pick = {
            let mut s = self.core.lock();
            // Ready tasks that still exist and whose process isn't paused.
            let stale: Vec<u64> = s
                .ready
                .iter()
                .copied()
                .filter(|id| !self.tasks.contains_key(id))
                .collect();
            for id in stale {
                s.ready.remove(&id);
            }
            let runnable: Vec<u64> = s
                .ready
                .iter()
                .copied()
                .filter(|id| {
                    self.tasks
                        .get(id)
                        .is_some_and(|t| !s.paused.contains(&t.proc))
                })
                .collect();
            if runnable.is_empty() {
                None
            } else {
                let i = usize::try_from(self.rng.below(runnable.len() as u64)).unwrap_or(0);
                let id = runnable[i];
                s.ready.remove(&id);
                Some(id)
            }
        };
        if let Some(id) = pick {
            if let Some(mut task) = self.tasks.remove(&id) {
                let waker = Waker::from(Arc::new(TaskWaker {
                    id,
                    core: self.core.clone(),
                }));
                let mut cx = Context::from_waker(&waker);
                if task.fut.as_mut().poll(&mut cx).is_pending() {
                    self.tasks.insert(id, task);
                }
            }
            self.adopt();
            return Step::Polled;
        }
        // Nothing runnable: jump to the next timer, bounded by `limit`.
        let mut s = self.core.lock();
        let next = s.timers.keys().next().map(|(d, _)| *d);
        match next {
            Some(d) if d <= limit => {
                s.now = s.now.max(d);
                let now = s.now;
                let due: Vec<(u64, u64)> = s
                    .timers
                    .range(..=(now, u64::MAX))
                    .map(|(k, _)| *k)
                    .collect();
                let wakers: Vec<Waker> = due.iter().filter_map(|k| s.timers.remove(k)).collect();
                drop(s);
                for w in wakers {
                    w.wake();
                }
                Step::Advanced(now)
            }
            _ => {
                if limit != u64::MAX && s.now < limit {
                    s.now = limit;
                    return Step::Advanced(limit);
                }
                Step::Idle
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn time_jumps_to_the_next_timer_and_order_follows_the_seed() {
        let order = |seed| {
            let mut ex = Executor::new(seed);
            let log = Arc::new(Mutex::new(Vec::new()));
            for i in 0..5u32 {
                let sleep = ex.core().sleeper();
                let log = log.clone();
                let core = ex.core().clone();
                ex.spawn(i, async move {
                    sleep.sleep(Duration::from_millis(10)).await;
                    log.lock().expect("lock").push((i, core.now()));
                });
            }
            while ex.step(u64::MAX) != Step::Idle {}
            let l = log.lock().expect("lock").clone();
            l
        };
        let a = order(1);
        assert_eq!(a.len(), 5);
        assert!(a.iter().all(|(_, t)| *t == 10_000_000), "{a:?}");
        assert_eq!(a, order(1), "same seed, same order");
        assert!((2..40).any(|s| order(s) != a), "other seeds, other orders");
    }

    #[test]
    fn killing_a_process_drops_its_tasks_and_pausing_stops_polling() {
        let mut ex = Executor::new(3);
        let runs: Arc<[AtomicU64; 3]> = Arc::new(Default::default());
        for p in [1u32, 2] {
            let runs = runs.clone();
            let sleep = ex.core().sleeper();
            ex.spawn(p, async move {
                loop {
                    runs[p as usize].fetch_add(1, Ordering::SeqCst);
                    sleep.sleep(Duration::from_millis(1)).await;
                }
            });
        }
        ex.pause(2);
        for _ in 0..20 {
            ex.step(u64::MAX);
        }
        assert!(runs[1].load(Ordering::SeqCst) > 1, "proc 1 ran");
        assert_eq!(runs[2].load(Ordering::SeqCst), 0, "paused proc 2 never ran");
        ex.kill(1);
        assert!(!ex.has_tasks(1));
        let one = runs[1].load(Ordering::SeqCst);
        ex.resume(2);
        for _ in 0..10 {
            ex.step(u64::MAX);
        }
        assert!(
            runs[2].load(Ordering::SeqCst) > 0,
            "proc 2 runs once resumed"
        );
        assert_eq!(
            runs[1].load(Ordering::SeqCst),
            one,
            "killed proc 1 never runs again"
        );
    }
}
