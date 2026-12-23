#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::{pending, ready};
use std::task::Poll;

use common::{Drops, Manual};
use sr_rt::{block_on, join2, join_all, oneshot, race2, race3, yield_now, Race2, Race3};

#[test]
fn yield_now_returns_pending_once_and_wakes_itself() {
    let mut yielding = Manual::new(yield_now());
    assert!(yielding.poll().is_pending());
    assert_eq!(yielding.wakes(), 1);
    assert!(yielding.poll().is_ready());
}

#[test]
fn race2_takes_the_first_in_argument_order_among_the_ready() {
    assert_eq!(block_on(race2(ready(1), ready(2))), Race2::First(1));
    assert_eq!(block_on(race2(pending::<u8>(), ready(2))), Race2::Second(2));
}

#[test]
fn race2_drops_the_loser_when_it_ends() {
    let drops = Drops::new();
    let token = drops.token();
    let (send, receive) = oneshot::channel();
    let mut race = Manual::new(race2(
        async move {
            let _token = token;
            pending::<()>().await;
        },
        receive,
    ));
    assert!(race.poll().is_pending());
    assert_eq!(drops.live(), 1);
    send.send(3).unwrap();
    assert_eq!(race.poll(), Poll::Ready(Race2::Second(Ok(3))));
    assert_eq!(drops.live(), 0);
}

#[test]
fn race2_keeps_a_future_that_is_passed_by_reference() {
    let (send, receive) = oneshot::channel();
    let mut kept = receive;
    assert_eq!(block_on(race2(&mut kept, ready(()))), Race2::Second(()));
    send.send(4).unwrap();
    assert_eq!(block_on(kept), Ok(4));
}

#[test]
fn race3_names_the_winner() {
    let never = pending::<u8>;
    assert_eq!(block_on(race3(ready(1), never(), never())), Race3::First(1));
    assert_eq!(
        block_on(race3(never(), ready(2), never())),
        Race3::Second(2)
    );
    assert_eq!(block_on(race3(never(), never(), ready(3))), Race3::Third(3));
}

#[test]
fn join2_waits_for_both() {
    let (send, receive) = oneshot::channel();
    let mut both = Manual::new(join2(ready(1), receive));
    assert!(both.poll().is_pending());
    assert!(both.poll().is_pending());
    send.send(2).unwrap();
    assert_eq!(both.poll(), Poll::Ready((1, Ok(2))));
}

#[test]
fn join_all_keeps_the_order_of_its_input() {
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..4).map(|_| oneshot::channel()).unzip();
    let mut all = Manual::new(join_all(receivers));
    assert!(all.poll().is_pending());
    for (n, send) in senders.into_iter().enumerate().rev() {
        send.send(n).unwrap();
        if n > 0 {
            assert!(all.poll().is_pending());
        }
    }
    assert_eq!(all.poll(), Poll::Ready(vec![Ok(0), Ok(1), Ok(2), Ok(3)]));
    assert_eq!(block_on(join_all(Vec::<std::future::Ready<u8>>::new())), []);
}
