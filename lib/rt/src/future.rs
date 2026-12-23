//! Small futures and combinators.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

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

/// What `future` returns if it is ready at the first poll. Its waker is never called, and it is dropped here.
pub fn now_or_never<F: Future>(future: F) -> Option<F::Output> {
    let mut future = Box::pin(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

/// Which of the two futures of [`race2`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Race2<A, B> {
    /// The first argument.
    First(A),
    /// The second argument.
    Second(B),
}

/// Which of the three futures of [`race3`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Race3<A, B, C> {
    /// The first argument.
    First(A),
    /// The second argument.
    Second(B),
    /// The third argument.
    Third(C),
}

/// The output of whichever future ends first. Both ready at once, the first argument wins. The other is dropped; pass
/// `&mut` of a boxed future to keep it.
pub async fn race2<A: Future, B: Future>(first: A, second: B) -> Race2<A::Output, B::Output> {
    let mut first = Box::pin(first);
    let mut second = Box::pin(second);
    poll_fn(move |cx| {
        if let Poll::Ready(output) = first.as_mut().poll(cx) {
            return Poll::Ready(Race2::First(output));
        }
        second.as_mut().poll(cx).map(Race2::Second)
    })
    .await
}

/// As [`race2`], for three.
pub async fn race3<A: Future, B: Future, C: Future>(
    first: A,
    second: B,
    third: C,
) -> Race3<A::Output, B::Output, C::Output> {
    let mut first = Box::pin(first);
    let mut second = Box::pin(second);
    let mut third = Box::pin(third);
    poll_fn(move |cx| {
        if let Poll::Ready(output) = first.as_mut().poll(cx) {
            return Poll::Ready(Race3::First(output));
        }
        if let Poll::Ready(output) = second.as_mut().poll(cx) {
            return Poll::Ready(Race3::Second(output));
        }
        third.as_mut().poll(cx).map(Race3::Third)
    })
    .await
}

/// Both outputs, with the futures run side by side on the calling task.
pub async fn join2<A: Future, B: Future>(first: A, second: B) -> (A::Output, B::Output) {
    let mut first = Some(Box::pin(first));
    let mut second = Some(Box::pin(second));
    let mut left = None;
    let mut right = None;
    poll_fn(move |cx| {
        poll_into(&mut first, &mut left, cx);
        poll_into(&mut second, &mut right, cx);
        match (left.take(), right.take()) {
            (Some(left), Some(right)) => Poll::Ready((left, right)),
            (first, second) => {
                left = first;
                right = second;
                Poll::Pending
            }
        }
    })
    .await
}

/// Every output, in the order of the input, with the futures run side by side on the calling task.
pub async fn join_all<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut running: Vec<_> = futures
        .into_iter()
        .map(|future| (Some(Box::pin(future)), None))
        .collect();
    poll_fn(move |cx| {
        for (future, output) in &mut running {
            poll_into(future, output, cx);
        }
        if running.iter().any(|(future, _)| future.is_some()) {
            return Poll::Pending;
        }
        Poll::Ready(running.drain(..).filter_map(|(_, output)| output).collect())
    })
    .await
}

fn poll_into<F: Future>(
    future: &mut Option<Pin<Box<F>>>,
    output: &mut Option<F::Output>,
    cx: &mut Context<'_>,
) {
    let Some(running) = future else {
        return;
    };
    if let Poll::Ready(ready) = running.as_mut().poll(cx) {
        *output = Some(ready);
        *future = None;
    }
}
