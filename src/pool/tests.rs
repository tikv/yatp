// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use crate::pool::*;
use crate::task::callback::Handle;
use futures_timer::Delay;
use rand::seq::SliceRandom;
use std::future::poll_fn;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::task::{Poll, Waker};
use std::thread;
use std::time::*;

#[test]
fn test_basic() {
    let pool = Builder::new("test_basic")
        .max_thread_count(4)
        .build_callback_pool();
    let (tx, rx) = mpsc::channel();

    // Task should be executed immediately.
    let t = tx.clone();
    pool.spawn(move |_: &mut Handle<'_>| t.send(1).unwrap());
    assert_eq!(Ok(1), rx.recv_timeout(Duration::from_secs(1)));

    // Tasks should be executed concurrently.
    let mut pairs = vec![];
    for _ in 0..4 {
        let (tx1, rx1) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();
        pool.spawn(move |_: &mut Handle<'_>| {
            let t = rx1.recv().unwrap();
            tx2.send(t).unwrap();
        });
        pairs.push((tx1, rx2));
    }
    pairs.shuffle(&mut rand::thread_rng());
    for (tx, rx) in pairs {
        let value: u64 = rand::random();
        tx.send(value).unwrap();
        assert_eq!(value, rx.recv_timeout(Duration::from_secs(1)).unwrap());
    }

    // A bunch of tasks should be executed correctly.
    let cases: Vec<_> = (10..1000).collect();
    for id in &cases {
        let t = tx.clone();
        let id = *id;
        pool.spawn(move |_: &mut Handle<'_>| t.send(id).unwrap());
    }
    let mut ans = vec![];
    for _ in 10..1000 {
        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        ans.push(r);
    }
    ans.sort();
    assert_eq!(cases, ans);

    // Shutdown should only wait for at most one tasks.
    for _ in 0..5 {
        let t = tx.clone();
        pool.spawn(move |_: &mut Handle<'_>| {
            thread::sleep(Duration::from_millis(100));
            t.send(0).unwrap();
        });
    }
    pool.shutdown();
    // After dropping this tx, all tx should be destructed.
    drop(tx);
    for _ in 0..4 {
        if rx.try_recv().is_err() {
            break;
        }
    }
    // After the pool is shut down, tasks in the queue should be dropped.
    // So we should get a Disconnected error.
    assert_eq!(Err(mpsc::TryRecvError::Disconnected), rx.try_recv());
}

#[test]
fn test_remote() {
    let pool = Builder::new("test_remote")
        .max_thread_count(4)
        .build_callback_pool();

    // Remote should work just like pool.
    let remote = pool.remote();
    let (tx, rx) = mpsc::channel();
    let t = tx.clone();
    remote.spawn(move |_: &mut Handle<'_>| t.send(1).unwrap());
    assert_eq!(Ok(1), rx.recv_timeout(Duration::from_millis(500)));

    for _ in 0..5 {
        let t = tx.clone();
        remote.spawn(move |_: &mut Handle<'_>| {
            thread::sleep(Duration::from_millis(100));
            t.send(0).unwrap();
        });
    }
    drop(tx);
    // Shutdown should stop processing tasks.
    pool.shutdown();
    // Each thread should only wait for at most one tasks after shutdown.
    for _ in 0..4 {
        if rx.try_recv().is_err() {
            break;
        }
    }
    assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

#[test]
fn test_shutdown_in_pool() {
    let pool = Builder::new("test_shutdown_in_pool")
        .max_thread_count(4)
        .build_callback_pool();
    let remote = pool.remote().clone();
    let (tx, rx) = mpsc::channel();
    remote.spawn(move |_: &mut Handle<'_>| {
        pool.shutdown();
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
}

#[test]
fn test_shutdown_with_futures() {
    let pool = Builder::new("test_shutdown_with_futures")
        .max_thread_count(2)
        .build_future_pool();
    let remote = pool.remote().clone();
    let (tx, rx) = mpsc::channel::<()>();

    // One future will be notified after 300ms.
    let tx2 = tx.clone();
    remote.spawn(async move {
        Delay::new(Duration::from_millis(300)).await;
        drop(tx2);
    });

    // Two futures running in the pool.
    thread::sleep(Duration::from_millis(50));
    let tx2 = tx.clone();
    remote.spawn(async move {
        thread::sleep(Duration::from_millis(100));
        drop(tx2);
    });
    let tx2 = tx.clone();
    remote.spawn(async move {
        thread::sleep(Duration::from_millis(100));
        drop(tx2);
    });

    // One future in the queue.
    thread::sleep(Duration::from_millis(50));
    let tx = tx;
    remote.spawn(async move {
        drop(tx);
    });

    // Before the pool is shut down, txs are not all dropped.
    assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));

    drop(remote);
    drop(pool);

    // All txs should be dropped. No future leaks.
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(500)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn test_scale_up_workers() {
    let pool = Builder::new("test_scale_up")
        .max_thread_count(4)
        .core_thread_count(2)
        .build_callback_pool();

    // Make sure all workers have run and gone to sleep before spawn new tasks
    thread::sleep(Duration::from_secs(1));

    let mut sync_txs = vec![];
    // Block all runnable (`core_thread_count`) threads
    for _ in 0..2 {
        let (tx, rx) = mpsc::sync_channel::<()>(0);
        pool.spawn(move |_: &mut Handle<'_>| rx.recv().unwrap());
        sync_txs.push(tx);
    }

    // Make sure all block tasks have been dispatched to `core_thread_count` threads,
    // as the above block tasks may be pulled to one thread at once, then stealed
    // by the other thread, which cause the below task is executed first.
    thread::sleep(Duration::from_secs(1));

    let (tx, rx) = mpsc::channel();
    let tx1 = tx.clone();
    pool.spawn(move |_: &mut Handle<'_>| tx1.send(1).unwrap());
    // No runnable threads, so it should time out
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    // Scale up one worker
    pool.scale_workers(3);
    // Due to the current implementation, the scale up can't be triggered until a new
    // task has been spawned, so it should still time out
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    // Spawn a new task to trigger scale up
    pool.spawn(move |_: &mut Handle<'_>| tx.send(2).unwrap());
    // Spawn should success, and handle the two tasks by the spawned order
    assert_eq!(Ok(1), rx.recv_timeout(Duration::from_secs(1)));
    assert_eq!(Ok(2), rx.recv_timeout(Duration::from_secs(1)));

    // Block the new scaled thread, to prove only scaled one thread
    let (tx, rx) = mpsc::sync_channel::<()>(0);
    pool.spawn(move |_: &mut Handle<'_>| rx.recv().unwrap());
    sync_txs.push(tx);

    let (tx, rx) = mpsc::channel();
    pool.spawn(move |_: &mut Handle<'_>| tx.send(1).unwrap());
    // The scaled thread has been blocked, no more runnable threads, so it should time out
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Wake up the threads that were previously blocked by the task
    for tx in sync_txs {
        tx.send(()).unwrap();
    }

    pool.shutdown();
}

#[test]
fn test_scale_down_workers() {
    let pool = Builder::new("test_scale_down")
        .max_thread_count(4)
        .core_thread_count(3)
        .build_callback_pool();

    // Make sure all workers have run and gone to sleep before spawn new tasks
    thread::sleep(Duration::from_secs(1));

    let mut sync_txs = vec![];
    // Block all runnable (`core_thread_count`) threads
    for _ in 0..3 {
        let (tx, rx) = mpsc::sync_channel::<()>(0);
        pool.spawn(move |_: &mut Handle<'_>| rx.recv().unwrap());
        sync_txs.push(tx);
    }

    // Make sure all block tasks have been dispatched to `core_thread_count` threads,
    // as the above block tasks may be pulled by one thread at once, then stealed
    // by other threads, which will cause the below task is executed first.
    thread::sleep(Duration::from_secs(1));

    let (tx, rx) = mpsc::channel();
    pool.spawn(move |_: &mut Handle<'_>| tx.send(1).unwrap());
    // No runnable threads, so it should time out
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Scale down two workers
    pool.scale_workers(1);
    // Due to the current implementation, the scale down can't be triggered until thread
    // finished tasks and go to sleep, so wake up them all to finish tasks first.
    for tx in sync_txs {
        tx.send(()).unwrap();
    }

    // Make sure all threads have gone to sleep before spawn a lot of new tasks
    thread::sleep(Duration::from_secs(1));

    let (tx, rx) = mpsc::channel();
    // A bunch of tasks should be executed correctly, and as there's only one worker, the
    // handled order should be the same as spawn order.
    let cases: Vec<_> = (10..1000).collect();
    for id in &cases {
        let t = tx.clone();
        let id = *id;
        pool.spawn(move |_: &mut Handle<'_>| t.send(id).unwrap());
    }
    let mut ans = vec![];
    for _ in 10..1000 {
        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        ans.push(r);
    }
    assert_eq!(cases, ans);

    pool.shutdown();
}

#[test]
fn test_spawn_right_after_build_with_surplus_workers() {
    // Regression test for the lost wakeup introduced by #96.
    //
    // A pool whose `max_thread_count` exceeds `core_thread_count` spawns
    // surplus workers that park without ever popping. `active_workers` used to
    // be seeded with `max_thread_count`, so until every surplus worker had
    // parked once, `ensure_workers` believed enough workers were awake and
    // skipped waking a core worker. A task pushed in that window (which is
    // exactly when callers spawn their first long-lived task) could sit in the
    // injector forever. The window is only a few hundred microseconds wide, so
    // build many pools to hit it reliably.
    for i in 0..200 {
        let pool = Builder::new(format!("test_surplus_wake_{}", i))
            .min_thread_count(1)
            .core_thread_count(2)
            .max_thread_count(16)
            .build_callback_pool();
        let (tx, rx) = mpsc::channel();
        pool.spawn(move |_: &mut Handle<'_>| tx.send(()).unwrap());
        assert_eq!(
            Ok(()),
            rx.recv_timeout(Duration::from_secs(2)),
            "task spawned right after build never ran (iteration {})",
            i
        );
        // Shutdown must also complete while surplus workers may still be on
        // their way to their first park.
        pool.shutdown();
    }
}

#[test]
fn test_active_workers_tracks_core_after_scaling() {
    // Surplus workers must not be counted as active, before or after scaling.
    // A push into an idle pool has to wake a core worker regardless of how
    // many times the core line has moved.
    let pool = Builder::new("test_surplus_scaling")
        .min_thread_count(1)
        .core_thread_count(2)
        .max_thread_count(4)
        .build_callback_pool();
    // Let every worker reach its first park.
    thread::sleep(Duration::from_millis(200));

    let (tx, rx) = mpsc::channel();
    for round in 0..3 {
        // Scale down to a single core worker and back up again, so workers
        // cross the core line in both directions.
        pool.scale_workers(1);
        let t = tx.clone();
        pool.spawn(move |_: &mut Handle<'_>| t.send((round, 1)).unwrap());
        assert_eq!(Ok((round, 1)), rx.recv_timeout(Duration::from_secs(1)));
        thread::sleep(Duration::from_millis(50));

        pool.scale_workers(4);
        let t = tx.clone();
        pool.spawn(move |_: &mut Handle<'_>| t.send((round, 2)).unwrap());
        assert_eq!(Ok((round, 2)), rx.recv_timeout(Duration::from_secs(1)));
        thread::sleep(Duration::from_millis(50));
    }

    // With all four workers eligible, four blocking tasks plus one more must
    // all make progress.
    let mut sync_txs = vec![];
    for _ in 0..4 {
        let (btx, brx) = mpsc::sync_channel::<()>(0);
        pool.spawn(move |_: &mut Handle<'_>| brx.recv().unwrap());
        sync_txs.push(btx);
    }
    let t = tx.clone();
    pool.spawn(move |_: &mut Handle<'_>| t.send((9, 9)).unwrap());
    for btx in sync_txs {
        btx.send(()).unwrap();
    }
    assert_eq!(Ok((9, 9)), rx.recv_timeout(Duration::from_secs(1)));
    pool.shutdown();
}

#[test]
fn test_scale_between_freeze_and_build() {
    // `freeze` hands out a `Remote` before `LazyBuilder::build` creates the
    // workers. A `scale_workers` call in that window must not desynchronize
    // `active_workers` from the set of workers that consider themselves
    // counted: scaling down used to leave the counter above the core count
    // (so pushes never woke the remaining core worker), and scaling up used to
    // make more workers decrement than were seeded (underflow).
    for (core, scaled) in [(2, 1), (1, 2), (4, 1), (1, 4)] {
        for i in 0..20 {
            let (remote, lazy) =
                Builder::new(format!("test_freeze_scale_{}_{}_{}", core, scaled, i))
                    .min_thread_count(1)
                    .core_thread_count(core)
                    .max_thread_count(4)
                    .freeze::<crate::task::callback::TaskCell>();
            remote.scale_workers(scaled);
            let pool = lazy.build(CloneRunnerBuilder(crate::task::callback::Runner::default()));
            // Let every worker reach its first park, then push into an idle
            // pool: the push must wake an eligible worker.
            thread::sleep(Duration::from_millis(50));
            let (tx, rx) = mpsc::channel();
            for _ in 0..3 {
                let t = tx.clone();
                pool.spawn(move |_: &mut Handle<'_>| t.send(()).unwrap());
                assert_eq!(
                    Ok(()),
                    rx.recv_timeout(Duration::from_secs(2)),
                    "task stranded after scaling {} -> {} between freeze and build (iteration {})",
                    core,
                    scaled,
                    i
                );
                thread::sleep(Duration::from_millis(20));
            }
            pool.shutdown();
        }
    }
}

#[test]
fn test_scale_down_while_worker_busy_hands_off() {
    // A worker that is counted in `active_workers` and then scaled out of the
    // core set (while running a task, or because `scale_workers` raced with
    // its registration in `Local::new`) must wake a core worker when it
    // leaves the active set. Otherwise a task pushed while it was counted
    // stays in the injector: `ensure_workers` saw an active worker and skipped
    // the wake, and the now-surplus worker parks without popping.
    let pool = Builder::new("test_scale_down_busy")
        .min_thread_count(1)
        .core_thread_count(2)
        .max_thread_count(2)
        .build_callback_pool();
    thread::sleep(Duration::from_millis(100));

    let (tx, rx) = mpsc::channel();
    for i in 0..40 {
        pool.scale_workers(2);
        thread::sleep(Duration::from_millis(20));
        // Occupy one of the two core workers; the other one parks.
        let (block_tx, block_rx) = mpsc::sync_channel::<()>(0);
        pool.spawn(move |_: &mut Handle<'_>| block_rx.recv().unwrap());
        thread::sleep(Duration::from_millis(20));
        // Scale down so the busy worker may now be surplus, then push while it
        // is still counted.
        pool.scale_workers(1);
        let t = tx.clone();
        pool.spawn(move |_: &mut Handle<'_>| t.send(i).unwrap());
        thread::sleep(Duration::from_millis(20));
        block_tx.send(()).unwrap();
        assert_eq!(
            Ok(i),
            rx.recv_timeout(Duration::from_secs(2)),
            "task stranded after scaling down while a worker was busy (iteration {})",
            i
        );
    }
    pool.shutdown();
}

#[test]
fn test_wake_before_repoll_is_not_lost() {
    // A future wakes itself, so it is polled again at once, while another thread
    // makes it ready and wakes it too. That thread may find the task still
    // `NOTIFIED` and leave it alone. Then the new poll has to see that the
    // future is ready, otherwise nobody wakes the task again.
    const ROUNDS: usize = 200_000;
    let pool = Builder::new("test_wake_before_repoll")
        .max_thread_count(1)
        .build_future_pool();
    let asked = Arc::new(AtomicUsize::new(0));
    let ready = Arc::new(AtomicUsize::new(0));
    let (waker_tx, waker_rx) = mpsc::channel::<Waker>();
    let (done_tx, done_rx) = mpsc::channel();

    let (ask, is_ready) = (asked.clone(), ready.clone());
    pool.spawn(async move {
        let mut round = 0;
        let mut waiting = false;
        poll_fn(|cx| {
            if round == 0 {
                waker_tx.send(cx.waker().clone()).unwrap();
                round = 1;
            }
            // Nothing but a load before `Pending`: no other barrier hides a lost wakeup.
            if waiting {
                if is_ready.load(Ordering::Acquire) != round {
                    return Poll::Pending;
                }
                if round == ROUNDS {
                    return Poll::Ready(());
                }
                round += 1;
            }
            waiting = true;
            ask.store(round, Ordering::Release);
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
        done_tx.send(()).unwrap();
    });

    let waker = waker_rx.recv().unwrap();
    for round in 1..=ROUNDS {
        let start = Instant::now();
        while asked.load(Ordering::Acquire) != round {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "the wakeup of round {} is lost",
                round - 1
            );
            std::hint::spin_loop();
        }
        // Meet the next poll at another moment in each round.
        for _ in 0..round % 64 {
            std::hint::spin_loop();
        }
        ready.store(round, Ordering::Release);
        waker.wake_by_ref();
    }
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the last wakeup is lost");
    pool.shutdown();
}
