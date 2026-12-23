//! Small futures and combinators.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

/// A boxed future that may move between worker threads.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Lets the other ready tasks run before this one goes on.
pub async fn yield_now() {
    let mut has_yielded = false;
    poll_fn(move |cx| {
        if has_yielded {
            Poll::Ready(())
        } else {
            has_yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
