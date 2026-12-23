//! Futures that run side by side on the calling task and give their outputs as they end.

use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

/// A set of futures of one type. Every wake polls each of them, which suits small fan-outs.
pub struct FuturesUnordered<F> {
    running: Vec<Pin<Box<F>>>,
}

impl<F: Future> FuturesUnordered<F> {
    /// An empty set.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            running: Vec::new(),
        }
    }

    /// Adds a future. It runs when [`FuturesUnordered::next`] is polled.
    pub fn push(&mut self, future: F) {
        self.running.push(Box::pin(future));
    }

    /// Futures that have not ended.
    #[must_use]
    pub fn len(&self) -> usize {
        self.running.len()
    }

    /// Whether no future is left.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.running.is_empty()
    }

    /// The output of a future that ends, or `None` if there is none left. Dropping the wait keeps the futures.
    pub async fn next(&mut self) -> Option<F::Output> {
        poll_fn(|cx| {
            if self.running.is_empty() {
                return Poll::Ready(None);
            }
            let ended = self
                .running
                .iter_mut()
                .enumerate()
                .find_map(|(at, future)| match future.as_mut().poll(cx) {
                    Poll::Ready(output) => Some((at, output)),
                    Poll::Pending => None,
                });
            match ended {
                Some((at, output)) => {
                    drop(self.running.swap_remove(at));
                    Poll::Ready(Some(output))
                }
                None => Poll::Pending,
            }
        })
        .await
    }
}

impl<F: Future> Default for FuturesUnordered<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F> fmt::Debug for FuturesUnordered<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FuturesUnordered")
            .field("len", &self.running.len())
            .finish()
    }
}
