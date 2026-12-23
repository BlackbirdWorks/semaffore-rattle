//! Shared test support: a value that counts its own drops and tells a waiting thread of each.

#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Drops {
    live: Arc<AtomicUsize>,
    told: Arc<Mutex<Receiver<()>>>,
    tell: Sender<()>,
}

pub struct Token {
    live: Arc<AtomicUsize>,
    tell: Sender<()>,
}

impl Drops {
    pub fn new() -> Self {
        let (tell, told) = channel();
        Self {
            live: Arc::new(AtomicUsize::new(0)),
            told: Arc::new(Mutex::new(told)),
            tell,
        }
    }

    pub fn token(&self) -> Token {
        self.live.fetch_add(1, Ordering::SeqCst);
        Token {
            live: Arc::clone(&self.live),
            tell: self.tell.clone(),
        }
    }

    /// Tokens that are not dropped yet.
    pub fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    /// Blocks until `count` more tokens were dropped.
    pub fn wait(&self, count: usize) {
        let told = self.told.lock().unwrap();
        for _ in 0..count {
            told.recv().unwrap();
        }
    }
}

impl Drop for Token {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
        let _ = self.tell.send(());
    }
}

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Wake, Waker};

/// A future polled by hand, which counts the wakes it got.
pub struct Manual<F> {
    future: Pin<Box<F>>,
    wakes: Arc<Wakes>,
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl<F: Future> Manual<F> {
    pub fn new(future: F) -> Self {
        Self {
            future: Box::pin(future),
            wakes: Arc::default(),
        }
    }

    pub fn poll(&mut self) -> Poll<F::Output> {
        let waker = Waker::from(Arc::clone(&self.wakes));
        self.future.as_mut().poll(&mut Context::from_waker(&waker))
    }

    pub fn wakes(&self) -> usize {
        self.wakes.0.load(Ordering::SeqCst)
    }
}
