#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

//! A task parked at each await point of the crate is freed by abort and by shutdown, together with everything it
//! owns, including the channel ends that hold its own waker.

mod common;

use std::future::pending;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

use common::{Drops, Token};
use sr_rt::{
    block_on, mpsc, oneshot, race2, sleep, watch, BoxFuture, Config, JoinSet, ManualTimer, Mutex,
    Notify, Runtime, Semaphore,
};

const LONG: Duration = Duration::from_secs(600);

struct Point {
    name: &'static str,
    park: fn(&Runtime, Token) -> BoxFuture<()>,
}

fn points() -> Vec<Point> {
    vec![
        Point {
            name: "oneshot with its own sender",
            park: |_, token| {
                Box::pin(async move {
                    let (send, receive) = oneshot::channel::<()>();
                    let _keep = (token, send);
                    let _ = receive.await;
                })
            },
        },
        Point {
            name: "mpsc recv with its own sender",
            park: |_, token| {
                Box::pin(async move {
                    let (send, mut receive) = mpsc::channel::<()>(1);
                    let _keep = (token, send);
                    receive.recv().await;
                })
            },
        },
        Point {
            name: "mpsc send with its own receiver",
            park: |_, token| {
                Box::pin(async move {
                    let (send, _receive) = mpsc::channel(1);
                    let _keep = token;
                    send.send(()).await.unwrap();
                    let _ = send.send(()).await;
                })
            },
        },
        Point {
            name: "watch changed with its own sender",
            park: |_, token| {
                Box::pin(async move {
                    let (send, mut receive) = watch::channel(());
                    let _keep = (token, send);
                    let _ = receive.changed().await;
                })
            },
        },
        Point {
            name: "watch closed with its own receiver",
            park: |_, token| {
                Box::pin(async move {
                    let (send, _receive) = watch::channel(());
                    let _keep = token;
                    send.closed().await;
                })
            },
        },
        Point {
            name: "notified",
            park: |_, token| {
                Box::pin(async move {
                    let notify = Notify::new();
                    let _keep = token;
                    notify.notified().await;
                })
            },
        },
        Point {
            name: "semaphore",
            park: |_, token| {
                Box::pin(async move {
                    let semaphore = Arc::new(Semaphore::new(0));
                    let _keep = token;
                    let _ = semaphore.acquire_owned().await;
                })
            },
        },
        Point {
            name: "mutex held by itself",
            park: |_, token| {
                Box::pin(async move {
                    let mutex = Mutex::new(token);
                    let _first = mutex.lock().await;
                    let _ = mutex.lock().await;
                })
            },
        },
        Point {
            name: "sleep",
            park: |_, token| {
                let timer = ManualTimer::new();
                let sleeping = sleep(&timer, LONG);
                Box::pin(async move {
                    let _keep = (token, timer);
                    sleeping.await;
                })
            },
        },
        Point {
            name: "join of a task",
            park: |runtime, token| {
                let handle = runtime.handle();
                Box::pin(async move {
                    let _keep = token;
                    let _ = handle.spawn(pending::<()>()).await;
                })
            },
        },
        Point {
            name: "join set",
            park: |runtime, token| {
                let handle = runtime.handle();
                Box::pin(async move {
                    let mut set = JoinSet::new(&handle);
                    set.spawn(async move {
                        let _keep = token;
                        pending::<()>().await;
                    });
                    set.join_next().await;
                })
            },
        },
        Point {
            name: "place in the blocking queue",
            park: |runtime, token| {
                let handle = runtime.handle();
                Box::pin(async move {
                    // the first fills the one thread for as long as the gate is kept, the second the queue
                    let (gate, wait) = channel::<()>();
                    let (entered, running) = channel();
                    let _first = handle.spawn_blocking(move || {
                        entered.send(()).unwrap();
                        let _ = wait.recv();
                    });
                    running.recv().unwrap();
                    let second = handle.spawn_blocking(|| {});
                    let third = handle.spawn_blocking(move || drop(token));
                    // dropping the gate with the task lets the thread go
                    let _keep = (gate, second);
                    let _ = third.await;
                })
            },
        },
        Point {
            name: "race of two waits",
            park: |_, token| {
                Box::pin(async move {
                    let (stop, mut stopped) = watch::channel(false);
                    let notify = Notify::new();
                    let _keep = (token, stop);
                    race2(stopped.changed(), notify.notified()).await;
                })
            },
        },
    ]
}

fn runtime() -> Runtime {
    Runtime::with_config(Config::new(1).blocking_threads(1).blocking_queue(1)).unwrap()
}

/// Spawns the parked task and returns once it waits.
fn spawn_parked(runtime: &Runtime, point: &Point, drops: &Drops) -> sr_rt::JoinHandle<()> {
    let task = runtime.spawn((point.park)(runtime, drops.token()));
    // one worker: once this task ran, the parked one has been polled
    let marker = runtime.spawn(async {});
    block_on(marker).unwrap();
    task
}

#[test]
fn abort_frees_a_task_parked_at_any_await() {
    for point in &points() {
        let mut runtime = runtime();
        let drops = Drops::new();
        let task = spawn_parked(&runtime, point, &drops);
        assert!(!task.is_finished(), "{}", point.name);
        task.abort();
        assert!(block_on(task).is_err(), "{}", point.name);
        // children of the task are aborted by its drop and end a moment later
        drops.wait(1);
        assert_eq!(drops.live(), 0, "{}", point.name);
        assert!(runtime.shutdown(LONG).is_clean(), "{}", point.name);
    }
}

#[test]
fn shutdown_frees_a_task_parked_at_any_await() {
    for point in &points() {
        let mut runtime = runtime();
        let drops = Drops::new();
        let task = spawn_parked(&runtime, point, &drops);
        let report = runtime.shutdown(LONG);
        assert!(report.is_clean(), "{}: {report:?}", point.name);
        assert_eq!(drops.live(), 0, "{}", point.name);
        drop(task);
    }
}
