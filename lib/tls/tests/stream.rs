#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_tls::{PlainRead, TlsSession};
use support::{certs, drain, handshake, pair, Wire};

fn connected() -> (support::Session, support::Session) {
    let (mut client, mut server) = pair(&certs());
    handshake(&mut client, &mut server).expect("handshake");
    (client, server)
}

fn send_all(from: &mut support::Session, to: &mut support::Session, data: &[u8]) -> Vec<u8> {
    let mut wire = Wire::default();
    let (mut sent, mut got) = (0, Vec::new());
    let mut short_writes = 0;
    while got.len() < data.len() {
        // write until the session refuses more, so that its buffer limit is what stops the writer
        while sent < data.len() {
            let offered = &data[sent..data.len().min(sent + 1500)];
            let accepted = from.write_plain(offered);
            sent += accepted;
            if accepted < offered.len() {
                short_writes += 1;
                break;
            }
        }
        wire.carry(from, to).expect("carry");
        drain(to, &mut got);
    }
    if data.len() > 200_000 {
        assert!(short_writes > 0, "the buffer is bounded");
    }
    got
}

#[test]
fn a_mebibyte_passes_both_ways_through_bounded_buffers() {
    let (mut client, mut server) = connected();
    let data: Vec<u8> = (0..1_048_576_u32).map(|i| (i % 251) as u8).collect();
    assert_eq!(send_all(&mut client, &mut server, &data), data);
    assert_eq!(send_all(&mut server, &mut client, &data), data);
}

#[test]
fn a_session_that_is_not_read_stops_taking_bytes() {
    let (mut client, mut server) = connected();
    let data = [7_u8; 4096];
    let mut wire = Wire::default();
    let mut accepted = 0;
    for _ in 0..1000 {
        accepted += client.write_plain(&data);
        wire.carry(&mut client, &mut server).expect("carry");
    }
    assert!(accepted < 512 * 1024, "{accepted}");
    assert!(!wire.pending.is_empty());
}

#[test]
fn close_notify_ends_a_direction_cleanly_and_a_bare_end_does_not() {
    for (name, client_closes, notify) in [
        ("client notifies", true, true),
        ("server notifies", false, true),
        ("client vanishes", true, false),
        ("server vanishes", false, false),
    ] {
        let (mut client, mut server) = connected();
        let (from, to) = if client_closes {
            (&mut client, &mut server)
        } else {
            (&mut server, &mut client)
        };
        assert_eq!(from.write_plain(b"bye"), 3, "{name}");
        if notify {
            from.send_close_notify();
            assert_eq!(from.write_plain(b"late"), 0, "{name}");
        }
        Wire::default().carry(from, to).expect(name);
        let mut got = Vec::new();
        let before = drain(to, &mut got);
        assert_eq!(got, b"bye", "{name}");
        if notify {
            assert_eq!(before, PlainRead::CleanEof, "{name}");
            to.transport_eof();
            assert_eq!(drain(to, &mut got), PlainRead::CleanEof, "{name}");
        } else {
            assert_eq!(before, PlainRead::WouldBlock, "{name}");
            assert!(to.wants_read(), "{name}");
            to.transport_eof();
            assert!(!to.wants_read(), "{name}");
            assert_eq!(drain(to, &mut got), PlainRead::UncleanEof, "{name}");
        }
    }
}

#[test]
fn an_empty_buffer_reads_nothing_and_is_not_an_end() {
    let (_, mut server) = connected();
    assert_eq!(server.read_plain(&mut []), Ok(PlainRead::Data(0)));
    assert_eq!(server.read_tls(&[]), 0);
    assert_eq!(drain(&mut server, &mut Vec::new()), PlainRead::WouldBlock);
}

/// Foreign code runs on its caller's stack, 100 KiB unless the Rattle build asks for more.
#[test]
fn a_handshake_fits_a_small_stack() {
    let made = certs();
    std::thread::Builder::new()
        .stack_size(100 * 1024)
        .spawn(move || {
            let (mut client, mut server) = pair(&made);
            handshake(&mut client, &mut server).expect("handshake");
        })
        .expect("thread")
        .join()
        .expect("no overflow");
}
