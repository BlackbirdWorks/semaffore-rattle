#![allow(clippy::unwrap_used)]

//! Error texts, and `Debug` forms that never print a carried value.

use sr_rt::{
    block_on, mpsc, oneshot, watch, AcquireError, Elapsed, JoinSet, ManualTimer, Mutex, Notify,
    Runtime, Semaphore, ThreadTimer, TryAcquireError, TryLockError,
};

#[test]
fn errors_say_what_happened_without_the_value() {
    let runtime = Runtime::new(1).unwrap();
    let task = runtime.spawn(std::future::pending::<()>());
    task.abort();
    let cancelled = block_on(task).unwrap_err();
    let texts = [
        (cancelled.to_string(), "the task was cancelled"),
        (AcquireError.to_string(), "the semaphore is closed"),
        (TryAcquireError::NoPermits.to_string(), "no permit is free"),
        (
            TryAcquireError::Closed.to_string(),
            "the semaphore is closed",
        ),
        (TryLockError.to_string(), "the lock is held"),
        (Elapsed.to_string(), "the deadline has passed"),
        (oneshot::RecvError.to_string(), "the sender was dropped"),
        (watch::RecvError.to_string(), "the sender was dropped"),
        (watch::SendError("v").to_string(), "no receiver is left"),
        (mpsc::SendError("v").to_string(), "the channel is closed"),
        (
            mpsc::TrySendError::Full("v").to_string(),
            "the channel is full",
        ),
        (
            mpsc::TrySendError::Closed("v").to_string(),
            "the channel is closed",
        ),
        (format!("{:?}", watch::SendError("v")), "SendError(..)"),
        (format!("{:?}", mpsc::SendError("v")), "SendError(..)"),
        (format!("{:?}", mpsc::TrySendError::Full("v")), "Full(..)"),
        (
            format!("{:?}", mpsc::TrySendError::Closed("v")),
            "Closed(..)",
        ),
    ];
    for (got, want) in texts {
        assert_eq!(got, want);
    }
}

#[test]
fn debug_forms_name_the_type() {
    let runtime = Runtime::new(1).unwrap();
    let (one_send, one_receive) = oneshot::channel::<u8>();
    let (many_send, many_receive) = mpsc::channel::<u8>(1);
    let (watch_send, watch_receive) = watch::channel(0_u8);
    let mutex = Mutex::new(7_u8);
    let mut set = JoinSet::new(&runtime.handle());
    set.spawn(async {});
    let task = runtime.spawn(async {});
    let guard = mutex.try_lock().unwrap();
    let forms = [
        (format!("{runtime:?}"), "Runtime"),
        (format!("{:?}", runtime.handle()), "Handle"),
        (format!("{task:?}"), "JoinHandle"),
        (format!("{:?}", task.abort_handle()), "AbortHandle"),
        (format!("{set:?}"), "JoinSet"),
        (format!("{one_send:?}"), "Sender"),
        (format!("{one_receive:?}"), "Receiver"),
        (format!("{many_send:?}"), "Sender"),
        (format!("{many_receive:?}"), "Receiver"),
        (format!("{watch_send:?}"), "Sender"),
        (format!("{watch_receive:?}"), "Receiver"),
        (format!("{mutex:?}"), "Mutex"),
        (format!("{guard:?}"), "7"),
        (format!("{:?}", Semaphore::new(1)), "Semaphore"),
        (format!("{:?}", Notify::default()), "Notify"),
        (format!("{:?}", ManualTimer::new()), "ManualTimer"),
        (format!("{:?}", ThreadTimer::new().unwrap()), "ThreadTimer"),
    ];
    for (got, name) in forms {
        assert!(got.starts_with(name), "{got} does not start with {name}");
    }
}
