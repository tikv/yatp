// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

//! This module implements how task are pushed and polled. Threads are
//! woken up when new tasks arrived and go to sleep when there are no
//! tasks waiting to be handled.

use crate::pool::SchedConfig;
use crate::queue::{Extras, LocalQueue, Pop, PopResult, TaskCell, TaskInjector, WithExtras};
use crossbeam_utils::CachePadded;
use fail::fail_point;
use parking_lot_core::{FilterOp, ParkResult, ParkToken, UnparkToken};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Weak,
};
use std::time::Instant;

// crossbeam_utils::CachePadded is used to isolate active_workers to its
// own cache line, preventing false sharing with global_queue in QueueCore.

/// An usize is used to trace the threads that are working actively.
/// To save additional memory and atomic operation, the number and
/// shutdown hint are merged into one number in the following format
/// ```text
/// 0...00
/// ^    ^
/// |    The least significant bit indicates whether the queue is shutting down.
/// Bits represent the thread count
/// ```
const SHUTDOWN_BIT: usize = 1;
const WORKER_COUNT_SHIFT: usize = 1;
const WORKER_COUNT_BASE: usize = 2;

/// Checks if shutdown bit is set.
pub fn is_shutdown(cnt: usize) -> bool {
    cnt & SHUTDOWN_BIT == SHUTDOWN_BIT
}

/// The core of queues.
///
/// Every thread pool instance should have one and only `QueueCore`. It's
/// saved in an `Arc` and shared between all worker threads and remote handles.
pub(crate) struct QueueCore<T> {
    global_queue: TaskInjector<T>,
    active_workers: CachePadded<AtomicUsize>,
    config: SchedConfig,
}

impl<T> QueueCore<T> {
    pub fn new(global_queue: TaskInjector<T>, config: SchedConfig) -> QueueCore<T> {
        // Normalize `core_thread_count` the same way `Builder::freeze_with_queue`
        // does, so callers that construct a `SchedConfig` by hand (tests via
        // `build_spawn`) start from a consistent value.
        let mut core_thread_count = config.core_thread_count.load(Ordering::Acquire);
        if core_thread_count == 0 || core_thread_count > config.max_thread_count {
            core_thread_count = config.max_thread_count;
        }
        config
            .core_thread_count
            .store(core_thread_count, Ordering::Release);
        // `active_workers` counts workers that are awake *and* eligible to pop
        // tasks, i.e. workers with `id <= core_thread_count`. Surplus workers
        // (`id > core_thread_count`) never pop after scale-down, so they must
        // never be counted: otherwise `ensure_workers` believes there are
        // pullers available and skips waking a core worker, leaving pushed
        // tasks stranded until an unrelated later push.
        //
        // The counter starts at zero and each eligible worker registers itself
        // in `Local::new`. Seeding it here from `core_thread_count` would be
        // wrong: `Builder::freeze_with_queue` hands out a `Remote` before
        // `LazyBuilder::build` creates the workers, and a `scale_workers` call
        // in between would leave the seed and the set of counted workers out
        // of sync (stranding tasks on scale-down, underflowing on scale-up).
        QueueCore {
            global_queue,
            active_workers: CachePadded::new(AtomicUsize::new(0)),
            config,
        }
    }

    /// Ensures there are enough workers to handle pending tasks.
    ///
    /// If the method is going to wake up any threads, source is used to trace who triggers
    /// the action.
    pub fn ensure_workers(&self, source: usize) {
        let cnt = self.active_workers.load(Ordering::Acquire);
        if (cnt >> WORKER_COUNT_SHIFT) >= self.config.core_thread_count.load(Ordering::Acquire)
            || is_shutdown(cnt)
        {
            return;
        }

        self.wake_one_core_worker(source);
    }

    fn wake_one_core_worker(&self, source: usize) {
        let addr = self as *const QueueCore<T> as usize;
        let mut unparked_once = false;

        unsafe {
            parking_lot_core::unpark_filter(
                addr,
                |p: ParkToken| {
                    if !unparked_once
                        && p.0 <= self.config.core_thread_count.load(Ordering::Acquire)
                    {
                        unparked_once = true;
                        FilterOp::Unpark
                    } else {
                        FilterOp::Skip
                    }
                },
                |_| UnparkToken(source),
            );
        }
    }

    /// Sets the shutdown bit and notify all threads.
    ///
    /// `source` is used to trace who triggers the action.
    pub fn mark_shutdown(&self, source: usize) {
        self.active_workers.fetch_or(SHUTDOWN_BIT, Ordering::AcqRel);
        let addr = self as *const QueueCore<T> as usize;
        unsafe {
            parking_lot_core::unpark_all(addr, UnparkToken(source));
        }
    }

    /// Checks if the thread pool is shutting down.
    pub fn is_shutdown(&self) -> bool {
        let cnt = self.active_workers.load(Ordering::Acquire);
        is_shutdown(cnt)
    }

    /// Marks the current thread in sleep state.
    ///
    /// It can be marked as sleep only when the pool is not shutting down.
    pub fn mark_sleep(&self) -> bool {
        let mut cnt = self.active_workers.load(Ordering::Acquire);
        loop {
            if is_shutdown(cnt) {
                return false;
            }

            match self.active_workers.compare_exchange_weak(
                cnt,
                cnt - WORKER_COUNT_BASE,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(n) => cnt = n,
            }
        }
    }

    /// Marks current thread as woken up states.
    pub fn mark_woken(&self) {
        let mut cnt = self.active_workers.load(Ordering::Acquire);
        loop {
            match self.active_workers.compare_exchange_weak(
                cnt,
                cnt + WORKER_COUNT_BASE,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(n) => cnt = n,
            }
        }
    }

    /// Scale workers.
    pub fn scale_workers(&self, mut new_thread_count: usize) {
        if new_thread_count == 0 || new_thread_count > self.config.max_thread_count {
            new_thread_count = self.config.max_thread_count;
        } else if new_thread_count < self.config.min_thread_count {
            new_thread_count = self.config.min_thread_count;
        }
        self.config
            .core_thread_count
            .store(new_thread_count, Ordering::Release);
    }

    pub fn config(&self) -> &SchedConfig {
        &self.config
    }
}

impl<T: TaskCell + Send> QueueCore<T> {
    /// Pushes the task to global queue.
    ///
    /// `source` is used to trace who triggers the action.
    fn push(&self, source: usize, task: T) {
        self.global_queue.push(task);
        self.ensure_workers(source);
    }

    fn default_extras(&self) -> Extras {
        self.global_queue.default_extras()
    }
}

/// Submits tasks to associated thread pool.
///
/// Note that thread pool can be shutdown and dropped even not all remotes are
/// dropped.
pub struct Remote<T> {
    pub(crate) core: Arc<QueueCore<T>>,
}

impl<T: TaskCell + Send + 'static> Remote<T> {
    pub(crate) fn new(core: Arc<QueueCore<T>>) -> Remote<T> {
        Remote { core }
    }

    /// Submits a task to the thread pool.
    pub fn spawn(&self, task: impl WithExtras<T>) {
        let t = task.with_extras(|| self.core.default_extras());
        self.core.push(0, t);
    }

    /// Scales workers of the thread pool.
    pub fn scale_workers(&self, new_thread_count: usize) {
        self.core.scale_workers(new_thread_count)
    }

    /// Attempts to evict the lowest-priority task from the global queue if the
    /// incoming priority is strictly higher (lower numeric value).
    ///
    /// Returns `Some(task)` on successful eviction, or `None` if:
    /// - The pool is shut down.
    /// - The queue is empty.
    /// - The incoming priority is not strictly higher than the lowest queued.
    /// - A concurrent caller already removed the candidate (best-effort).
    /// - The pool does not use a priority queue.
    ///
    /// Callers may retry on `None` if they need stronger guarantees under
    /// contention.
    pub fn try_evict_lowest(&self, incoming_priority: u64) -> Option<T> {
        if self.core.is_shutdown() {
            return None;
        }
        self.core.global_queue.try_evict_lowest(incoming_priority)
    }

    pub(crate) fn stop(&self) {
        self.core.mark_shutdown(0);
    }
}

impl<T> Clone for Remote<T> {
    fn clone(&self) -> Remote<T> {
        Remote {
            core: self.core.clone(),
        }
    }
}

/// Note that implements of Runner assumes `Remote` is `Sync` and `Send`.
/// So we need to use assert trait to ensure the constraint at compile time
/// to avoid future breaks.
#[allow(dead_code)]
trait AssertSync: Sync {}
impl<T: Send> AssertSync for Remote<T> {}
#[allow(dead_code)]
trait AssertSend: Send {}
impl<T: Send> AssertSend for Remote<T> {}

/// `WeakRemote` is a weak reference to the inner queue.
pub(crate) struct WeakRemote<T> {
    core: Weak<QueueCore<T>>,
}

impl<T: TaskCell + Send> WeakRemote<T> {
    /// Upgrade a `WeakRemote` to `Remote`.
    pub fn upgrade(&self) -> Option<Remote<T>> {
        self.core.upgrade().map(|core| Remote { core })
    }

    /// Returns the ptr of the inner queue core.
    pub fn as_core_ptr(&self) -> *const QueueCore<T> {
        self.core.as_ptr()
    }
}

impl<T> Clone for WeakRemote<T> {
    fn clone(&self) -> WeakRemote<T> {
        WeakRemote {
            core: self.core.clone(),
        }
    }
}

impl<T: Send> AssertSync for WeakRemote<T> {}
impl<T: Send> AssertSend for WeakRemote<T> {}

/// Spawns tasks to the associated thread pool.
///
/// It's different from `Remote` because it submits tasks to the local queue
/// instead of global queue, so new tasks can take advantage of cache
/// coherence.
pub struct Local<T> {
    id: usize,
    local_queue: LocalQueue<T>,
    core: Arc<QueueCore<T>>,
    /// Whether this worker is currently included in `QueueCore::active_workers`.
    ///
    /// Only workers that are awake and eligible to pop (`id <= core_thread_count`)
    /// are counted. A surplus worker is uncounted for as long as it stays above
    /// the core line, no matter how many times it parks and unparks.
    counted: bool,
}

impl<T: TaskCell + Send> Local<T> {
    pub(crate) fn new(id: usize, local_queue: LocalQueue<T>, core: Arc<QueueCore<T>>) -> Local<T> {
        // Register with `active_workers` here rather than seeding the counter
        // in `QueueCore::new`, so the counter always reflects exactly the set
        // of workers that will later decrement it, whatever the core count was
        // when the `QueueCore` was built. If the core count changes before this
        // worker's thread first parks, the park path reconciles `counted` with
        // eligibility exactly once.
        let counted = id <= core.config.core_thread_count.load(Ordering::Acquire);
        if counted {
            core.mark_woken();
        }
        Local {
            id,
            local_queue,
            core,
            counted,
        }
    }

    /// Spawns a task to the local queue.
    pub fn spawn(&mut self, task: impl WithExtras<T>) {
        let t = task.with_extras(|| self.local_queue.default_extras());
        self.local_queue.push(t);
    }

    /// Spawns a task to the remote queue.
    pub fn spawn_remote(&self, task: impl WithExtras<T>) {
        let t = task.with_extras(|| self.local_queue.default_extras());
        self.core.push(self.id, t);
    }

    /// Gets a remote so that tasks can be spawned from other threads.
    pub fn remote(&self) -> Remote<T> {
        Remote::new(self.core.clone())
    }

    pub(crate) fn weak_remote(&self) -> WeakRemote<T> {
        WeakRemote {
            core: Arc::downgrade(&self.core),
        }
    }

    pub(crate) fn core(&self) -> &Arc<QueueCore<T>> {
        &self.core
    }

    pub(crate) fn pop(&mut self) -> PopResult<T> {
        self.local_queue.pop()
    }

    pub(crate) fn is_scaled_down_worker(&self) -> bool {
        self.id > self.core.config.core_thread_count.load(Ordering::Acquire)
    }

    /// Whether this worker should park instead of picking up more work.
    /// Custom queues are exempt: their `Pending` deadline is only observed on
    /// the pop path, so a scaled-down worker still has to go through it.
    pub(crate) fn should_park_before_pop(&self) -> bool {
        !self.local_queue.may_defer() && self.is_scaled_down_worker()
    }

    pub(crate) fn drain(&mut self) {
        self.local_queue.drain();
    }

    /// Pops a task from the queue.
    ///
    /// If there are no tasks at the moment, it will go to sleep until woken
    /// up by other threads or until the next known pending-task retry time.
    pub(crate) fn pop_or_sleep(&mut self, initial_retry_at: Option<Instant>) -> Option<Pop<T>> {
        let address = &*self.core as *const QueueCore<T> as usize;
        let id = self.id;
        let mut timeout = initial_retry_at;

        while !self.core.is_shutdown() {
            let mut task = None;
            let mut next_timeout = None;
            let mut scaled_out = false;

            fail_point!("worker-pop-or-sleep-before-park");
            let park_result = unsafe {
                parking_lot_core::park(
                    address,
                    || {
                        // Returning false from validate aborts this park and
                        // makes parking_lot_core return ParkResult::Invalid.
                        // Use it when the decision to sleep needs to be
                        // changed after rechecking the queue.
                        let eligible =
                            id <= self.core.config.core_thread_count.load(Ordering::Acquire);
                        // Leave the active set exactly once, whether this worker
                        // is about to sleep as a core worker or has just been
                        // scaled out of the core set. A worker that is already
                        // uncounted (parked surplus worker re-parking) must not
                        // decrement again.
                        if self.counted {
                            if !self.core.mark_sleep() {
                                return false;
                            }
                            self.counted = false;
                            if !eligible {
                                // This worker was counted as an available
                                // puller until just now, so `ensure_workers`
                                // may have skipped waking a core worker for a
                                // task pushed in the meantime. Abort the park
                                // and hand off outside the park lock: the
                                // scale-down may have raced with registration
                                // in `Local::new` or with this worker running
                                // a task, and nothing else re-checks the queue.
                                scaled_out = true;
                                return false;
                            }
                        } else if self.core.is_shutdown() {
                            // `mark_sleep` doubles as the shutdown check for
                            // counted workers. An uncounted worker must check
                            // explicitly, or it could park after `mark_shutdown`
                            // has already run `unpark_all` and never wake up.
                            return false;
                        }
                        // If this thread is above core_thread_count, go to sleep
                        // without popping so scaled-down threads don't keep working.
                        if !eligible {
                            return true;
                        }
                        fail_point!("worker-pop-or-sleep-before-validate-pop");
                        match self.local_queue.pop() {
                            PopResult::Ready(t) => {
                                task = Some(t);
                                false
                            }
                            PopResult::Pending { retry_at } => match timeout {
                                Some(timeout) if retry_at >= timeout => true,
                                _ => {
                                    // The current park call cannot change its
                                    // timeout after validate has started. Abort
                                    // this park so the outer loop can retry
                                    // with a timeout that wakes no later than
                                    // retry_at.
                                    next_timeout = Some(retry_at);
                                    false
                                }
                            },
                            PopResult::Empty => true,
                        }
                    },
                    || {
                        fail_point!("worker-pop-or-sleep-before-sleep");
                    },
                    |_, _| {},
                    ParkToken(id),
                    timeout,
                )
            };
            fail_point!("worker-pop-or-sleep-after-park");

            // The worker is running again after park returns, whether it slept,
            // timed out, was unparked, or aborted the park from validate. Rejoin
            // the active set only if it is eligible to pop *now*: a worker that
            // is (still or newly) above the core line stays uncounted so that
            // `ensure_workers` keeps waking real core workers.
            if !self.counted && id <= self.core.config.core_thread_count.load(Ordering::Acquire) {
                self.core.mark_woken();
                self.counted = true;
            }

            if self.core.is_shutdown() {
                return None;
            }

            // If validate found a ready task, the park was aborted before the
            // thread actually slept. Return it immediately.
            if task.is_some() {
                return task;
            }

            // If validate found pending work that needs an earlier retry time,
            // retry park with the updated timeout. The current park call cannot
            // change its timeout after validate has started.
            if next_timeout.is_some() {
                timeout = next_timeout;
                continue;
            }

            if scaled_out {
                // Now that this worker has left the active set, let a core
                // worker pick up anything that was pushed while it was still
                // counted, then park without popping like any surplus worker.
                self.core.ensure_workers(id);
                continue;
            }

            if matches!(park_result, ParkResult::TimedOut | ParkResult::Unparked(_))
                && self.is_scaled_down_worker()
            {
                // This worker carried the pending retry timeout, or a push woke
                // it for a task, but it is no longer allowed to pop tasks after
                // scale-down. Wake a core worker to re-check the queue and
                // install its own timeout (or run ready work), then park this
                // worker without a deadline.
                self.core.wake_one_core_worker(id);
                timeout = None;
                continue;
            }

            // Otherwise the thread was either unparked, timed out, or the park
            // was aborted without a task, for example because shutdown made
            // mark_sleep fail. Let the worker loop re-check the pool state.
            return None;
        }
        None
    }

    /// Returns whether there are preemptive tasks to run.
    ///
    /// If the pool is not busy, other tasks should not preempt the current running task.
    pub(crate) fn need_preempt(&mut self) -> bool {
        fail_point!("need-preempt", |r| { r.unwrap().parse().unwrap() });
        self.local_queue.has_tasks_or_pull()
    }
}

/// Building remotes and locals from the given queue and configuration.
///
/// This is only for tests purpose so that a thread pool doesn't have to be
/// spawned to test a Runner.
pub fn build_spawn<T>(
    queue_type: impl Into<crate::queue::QueueType<T>>,
    config: SchedConfig,
) -> (Remote<T>, Vec<Local<T>>)
where
    T: TaskCell + Send,
{
    let queue_type = queue_type.into();
    let (global, locals) = crate::queue::build(queue_type, config.max_thread_count);
    let core = Arc::new(QueueCore::new(global, config));
    let l = locals
        .into_iter()
        .enumerate()
        .map(|(i, l)| Local::new(i + 1, l, core.clone()))
        .collect();
    let g = Remote::new(core);
    (g, l)
}
