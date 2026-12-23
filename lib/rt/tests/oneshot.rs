#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::task::Poll;

use common::{Drops, Manual};
use sr_rt::{oneshot, Runtime};

#[test]
fn a_value_wakes_the_waiting_receiver() {
    let (send, receive) = oneshot::channel();
    let mut receive = Manual::new(receive);
    assert!(receive.poll().is_pending());
    send.send(4).unwrap();
    assert_eq!(receive.wakes(), 1);
    assert_eq!(receive.poll(), Poll::Ready(Ok(4)));
}

#[test]
fn a_dropped_sender_wakes_the_receiver_with_an_error() {
    let (send, receive) = oneshot::channel::<u8>();
    let mut receive = Manual::new(receive);
    assert!(receive.poll().is_pending());
    drop(send);
    assert_eq!(receive.wakes(), 1);
    assert_eq!(receive.poll(), Poll::Ready(Err(oneshot::RecvError)));
}

#[test]
fn a_dropped_receiver_returns_the_value_to_the_sender() {
    let (send, receive) = oneshot::channel();
    assert!(!send.is_closed());
    drop(receive);
    assert!(send.is_closed());
    assert_eq!(send.send(5), Err(5));
}

#[test]
fn an_unreceived_value_is_dropped_with_the_receiver() {
    let drops = Drops::new();
    let (send, receive) = oneshot::channel();
    assert!(send.send(drops.token()).is_ok());
    drop(receive);
    assert_eq!(drops.live(), 0);
}

#[test]
fn many_values_arrive_across_workers() {
    let runtime = Runtime::new(4).unwrap();
    let handle = runtime.handle();
    let total = runtime.block_on(async {
        let mut total = 0_u32;
        for n in 0..2000 {
            let (send, receive) = oneshot::channel();
            let task = handle.spawn(async move { send.send(n).unwrap() });
            total += receive.await.unwrap();
            task.await.unwrap();
        }
        total
    });
    assert_eq!(total, 1_999_000);
}
