#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::task::Poll;

use common::{Drops, Manual};
use sr_rt::mpsc::{self, SendError, TrySendError};
use sr_rt::{block_on, Runtime};

#[test]
fn values_arrive_in_order_and_a_full_channel_refuses() {
    let (send, mut receive) = mpsc::channel(2);
    send.try_send(1).unwrap();
    send.try_send(2).unwrap();
    assert_eq!(send.try_send(3), Err(TrySendError::Full(3)));
    assert_eq!(block_on(receive.recv()), Some(1));
    send.try_send(3).unwrap();
    assert_eq!(block_on(receive.recv()), Some(2));
    assert_eq!(block_on(receive.recv()), Some(3));
}

#[test]
fn a_capacity_of_zero_holds_one() {
    let (send, _receive) = mpsc::channel(0);
    send.try_send(1).unwrap();
    assert_eq!(send.try_send(2), Err(TrySendError::Full(2)));
}

#[test]
fn senders_park_at_capacity_and_resume_in_order() {
    let (send, mut receive) = mpsc::channel(1);
    send.try_send(0).unwrap();
    let mut first = Manual::new(send.send(1));
    let mut second = Manual::new(send.send(2));
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    assert_eq!(block_on(receive.recv()), Some(0));
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    assert_eq!(send.try_send(9), Err(TrySendError::Full(9)));
    assert_eq!(first.poll(), Poll::Ready(Ok(())));
    assert!(second.poll().is_pending());
    assert_eq!(block_on(receive.recv()), Some(1));
    assert_eq!(second.poll(), Poll::Ready(Ok(())));
    assert_eq!(block_on(receive.recv()), Some(2));
}

#[test]
fn the_receiver_waits_and_is_woken_by_a_value() {
    let (send, mut receive) = mpsc::channel(1);
    let mut next = Manual::new(receive.recv());
    assert!(next.poll().is_pending());
    send.try_send(1).unwrap();
    assert_eq!(next.wakes(), 1);
    assert_eq!(next.poll(), Poll::Ready(Some(1)));
}

#[test]
fn the_last_sender_to_go_ends_the_receiver() {
    let (send, mut receive) = mpsc::channel(2);
    let other = send.clone();
    send.try_send(1).unwrap();
    drop(send);
    assert_eq!(block_on(receive.recv()), Some(1));
    let mut next = Manual::new(receive.recv());
    assert!(next.poll().is_pending());
    drop(other);
    assert_eq!(next.wakes(), 1);
    assert_eq!(next.poll(), Poll::Ready(None::<u8>));
}

#[test]
fn close_fails_waiting_senders_and_drains_the_buffer() {
    let (send, mut receive) = mpsc::channel(1);
    send.try_send(1).unwrap();
    let mut waiting = Manual::new(send.send(2));
    assert!(waiting.poll().is_pending());
    receive.close();
    assert_eq!(waiting.wakes(), 1);
    assert_eq!(waiting.poll(), Poll::Ready(Err(SendError(2))));
    assert!(send.is_closed());
    assert_eq!(send.try_send(3), Err(TrySendError::Closed(3)));
    assert_eq!(block_on(receive.recv()), Some(1));
    assert_eq!(block_on(receive.recv()), None);
}

#[test]
fn a_dropped_receiver_drops_what_was_buffered_and_fails_senders() {
    let drops = Drops::new();
    let (send, receive) = mpsc::channel(1);
    send.try_send(drops.token()).unwrap();
    let mut waiting = Manual::new(send.send(drops.token()));
    assert!(waiting.poll().is_pending());
    drop(receive);
    assert_eq!(waiting.wakes(), 1);
    assert!(matches!(waiting.poll(), Poll::Ready(Err(SendError(_)))));
    drop(waiting);
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_dropped_send_gives_up_its_place() {
    let drops = Drops::new();
    let (send, mut receive) = mpsc::channel(1);
    send.try_send(drops.token()).unwrap();
    let mut first = Manual::new(send.send(drops.token()));
    let mut second = Manual::new(send.send(drops.token()));
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    drop(block_on(receive.recv()));
    drop(first);
    assert!(matches!(second.poll(), Poll::Ready(Ok(()))));
    drop(block_on(receive.recv()));
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_task_that_holds_both_ends_is_freed_by_abort() {
    let drops = Drops::new();
    let runtime = Runtime::new(2).unwrap();
    let (send, mut receive) = mpsc::channel::<u8>(1);
    let token = drops.token();
    let (started, has_started) = std::sync::mpsc::channel();
    let task = runtime.spawn(async move {
        let _keep = (token, send);
        started.send(()).unwrap();
        receive.recv().await
    });
    has_started.recv().unwrap();
    drop(task);
    drops.wait(1);
    assert_eq!(drops.live(), 0);
}

#[test]
fn nothing_is_lost_with_many_senders_and_a_small_buffer() {
    let runtime = Runtime::new(4).unwrap();
    let (send, mut receive) = mpsc::channel(3);
    let senders: Vec<_> = (0..16_u64)
        .map(|sender| {
            let send = send.clone();
            runtime.spawn(async move {
                for n in 0..500 {
                    send.send((sender, n)).await.unwrap();
                }
            })
        })
        .collect();
    drop(send);
    let counts = runtime.block_on(async {
        let mut next = [0_u64; 16];
        while let Some((sender, n)) = receive.recv().await {
            let expected = next.get_mut(usize::try_from(sender).unwrap()).unwrap();
            assert_eq!(*expected, n, "sender {sender} out of order");
            *expected += 1;
        }
        for sender in senders {
            sender.await.unwrap();
        }
        next
    });
    assert_eq!(counts, [500; 16]);
}
