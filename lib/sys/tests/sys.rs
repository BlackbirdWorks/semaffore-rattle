#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::os::fd::AsRawFd;
use std::time::Duration;

use sr_sys::{connect, random, set_backlog, Event, EventFd, Poller};

const SOON: Option<Duration> = Some(Duration::from_secs(60));
const NOW: Option<Duration> = Some(Duration::ZERO);

#[test]
fn an_eventfd_wakes_a_poller_once_per_notify() {
    let poller = Poller::new().unwrap();
    let waker = EventFd::new().unwrap();
    poller.add(waker.as_raw_fd(), 7).unwrap();
    let mut events = Vec::new();
    poller.wait(&mut events, NOW).unwrap();
    let writable_only = Event {
        token: 7,
        readable: false,
        writable: true,
    };
    assert_eq!(events, [writable_only], "a new eventfd takes writes");
    waker.notify().unwrap();
    poller.wait(&mut events, SOON).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!((events[0].token, events[0].readable), (7, true));
    waker.drain().unwrap();
    waker.drain().unwrap();
    poller.wait(&mut events, NOW).unwrap();
    assert!(events.iter().all(|event| !event.readable), "edge triggered");
}

#[test]
fn a_deleted_descriptor_reports_nothing() {
    let poller = Poller::new().unwrap();
    let waker = EventFd::new().unwrap();
    poller.add(waker.as_raw_fd(), 1).unwrap();
    poller.delete(waker.as_raw_fd()).unwrap();
    waker.notify().unwrap();
    let mut events: Vec<Event> = Vec::new();
    poller.wait(&mut events, NOW).unwrap();
    assert_eq!(events, []);
    assert!(poller.delete(waker.as_raw_fd()).is_err());
}

#[test]
fn a_connect_does_not_block_and_ends_as_writable() {
    for address in ["127.0.0.1:0", "[::1]:0"] {
        let listener = TcpListener::bind(address).unwrap();
        set_backlog(&listener, 1024).unwrap();
        let mut stream = connect(listener.local_addr().unwrap()).unwrap();
        let poller = Poller::new().unwrap();
        poller.add(stream.as_raw_fd(), 3).unwrap();
        let mut events = Vec::new();
        poller.wait(&mut events, SOON).unwrap();
        assert!(events.iter().any(|event| event.writable), "{address}");
        assert!(stream.take_error().unwrap().is_none(), "{address}");
        let mut byte = [0];
        let kind = stream.read(&mut byte).unwrap_err().kind();
        assert_eq!(kind, ErrorKind::WouldBlock, "{address}");
        let (mut accepted, peer) = listener.accept().unwrap();
        assert_eq!(peer, stream.local_addr().unwrap(), "{address}");
        accepted.write_all(b"x").unwrap();
        poller.wait(&mut events, SOON).unwrap();
        assert!(events.iter().any(|event| event.readable), "{address}");
        stream.read_exact(&mut byte).unwrap();
        assert_eq!(byte, *b"x", "{address}");
    }
}

#[test]
fn random_fills_the_whole_buffer() {
    let mut first = [0; 4096];
    let mut second = [0; 4096];
    random(&mut first).unwrap();
    random(&mut second).unwrap();
    assert_ne!(first, second);
    assert_ne!(first[4000..], [0; 96]);
    random(&mut []).unwrap();
}
