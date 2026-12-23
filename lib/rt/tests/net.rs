#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::future::{poll_fn, Future};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use sr_rt::net::{lookup_host, TcpListener, TcpStream};
use sr_rt::{block_on, join2, join_all, oneshot, timeout, Handle, JoinSet, Runtime, ThreadTimer};

const LIMIT: Duration = Duration::from_secs(120);

/// Runs a test body as a task, so that a hang fails instead of blocking the suite.
fn run<F, Fut>(body: F)
where
    F: FnOnce(Handle) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let runtime = Runtime::new(4).unwrap();
    let timer = ThreadTimer::new().unwrap();
    let task = runtime.spawn(body(runtime.handle()));
    block_on(timeout(&timer, LIMIT, task)).unwrap().unwrap();
}

fn listen(handle: &Handle) -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

async fn pair(handle: &Handle) -> (TcpStream, TcpStream) {
    let (listener, address) = listen(handle);
    let (client, accepted) = join2(TcpStream::connect(handle, address), listener.accept()).await;
    (client.unwrap(), accepted.unwrap().0)
}

/// Polls once and says whether the future is still pending.
async fn is_pending<F: Future + Unpin>(future: &mut F) -> bool {
    poll_fn(|cx| Poll::Ready(pin!(&mut *future).poll(cx).is_pending())).await
}

async fn read_to_end(stream: &TcpStream) -> Vec<u8> {
    let mut all = Vec::new();
    let mut buffer = [0; 16 * 1024];
    loop {
        match stream.read(&mut buffer).await.unwrap() {
            0 => return all,
            count => all.extend_from_slice(&buffer[..count]),
        }
    }
}

#[test]
fn bytes_are_echoed_and_the_close_is_end_of_file() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await;
        assert_eq!(client.peer_addr().unwrap(), server.local_addr().unwrap());
        assert_eq!(server.peer_addr().unwrap(), client.local_addr().unwrap());
        client.set_nodelay(true).unwrap();
        assert!(client.nodelay().unwrap());
        client.write_all(b"ping").await.unwrap();
        let mut buffer = [0; 4];
        server.read_exact(&mut buffer).await.unwrap();
        assert_eq!(&buffer, b"ping");
        server.write_all(b"pong").await.unwrap();
        server.shutdown().unwrap();
        assert_eq!(read_to_end(&client).await, b"pong");
        let short = client.read_exact(&mut buffer).await.unwrap_err();
        assert_eq!(short.kind(), ErrorKind::UnexpectedEof);
        drop(client);
        assert_eq!(server.read(&mut buffer).await.unwrap(), 0);
    });
}

#[test]
fn large_transfers_pass_both_ways_at_once() {
    run(|handle| async move {
        const SIZE: usize = 16 * 1024 * 1024;
        let (client, server) = pair(&handle).await;
        let data: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
        let mut tasks = JoinSet::new(&handle);
        for stream in [client, server] {
            let stream = Arc::new(stream);
            let writer = Arc::clone(&stream);
            let sent = data.clone();
            let expected = data.clone();
            tasks.spawn(async move {
                writer.write_all(&sent).await.unwrap();
                writer.shutdown().unwrap();
            });
            tasks.spawn(async move {
                assert!(read_to_end(&stream).await == expected);
            });
        }
        while let Some(done) = tasks.join_next().await {
            done.unwrap();
        }
    });
}

#[test]
fn a_thousand_connections_pass_one_listener() {
    run(|handle| async move {
        const COUNT: usize = 1000;
        let (listener, address) = listen(&handle);
        let server = handle.clone();
        let accepts = handle.spawn(async move {
            let mut echoes = JoinSet::new(&server);
            for _ in 0..COUNT {
                let (stream, _) = listener.accept().await.unwrap();
                echoes.spawn(async move {
                    let mut buffer = [0; 8];
                    stream.read_exact(&mut buffer).await.unwrap();
                    stream.write_all(&buffer).await.unwrap();
                });
            }
            while let Some(done) = echoes.join_next().await {
                done.unwrap();
            }
        });
        let clients = (0..COUNT as u64).map(|i| {
            let handle = handle.clone();
            handle.clone().spawn(async move {
                let stream = TcpStream::connect(&handle, address).await.unwrap();
                stream.write_all(&i.to_le_bytes()).await.unwrap();
                let mut buffer = [0; 8];
                stream.read_exact(&mut buffer).await.unwrap();
                assert_eq!(u64::from_le_bytes(buffer), i);
            })
        });
        for done in join_all(clients).await {
            done.unwrap();
        }
        accepts.await.unwrap();
    });
}

#[test]
fn a_connect_to_a_closed_port_is_refused() {
    run(|handle| async move {
        let (listener, address) = listen(&handle);
        drop(listener);
        let error = TcpStream::connect(&handle, address).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    });
}

#[test]
fn a_close_with_unread_bytes_resets_the_peer() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await;
        client.write_all(b"unread").await.unwrap();
        let mut one = [0];
        server.read_exact(&mut one).await.unwrap();
        drop(server);
        let error = client.read(&mut one).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionReset);
    });
}

#[test]
fn a_dropped_read_loses_no_bytes() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await;
        let mut buffer = [0; 5];
        {
            let mut read = Box::pin(server.read(&mut buffer));
            assert!(is_pending(&mut read).await);
        }
        client.write_all(b"after").await.unwrap();
        server.read_exact(&mut buffer).await.unwrap();
        assert_eq!(&buffer, b"after");
    });
}

#[test]
fn a_write_parks_while_the_peer_does_not_read_and_resumes() {
    run(|handle| async move {
        let (client, server) = pair(&handle).await;
        // larger than any pair of socket buffers
        let data = vec![7; 64 * 1024 * 1024];
        let mut write = Box::pin(client.write_all(&data));
        assert!(is_pending(&mut write).await);
        let (written, read) = join2(
            async {
                write.await.unwrap();
                client.shutdown().unwrap();
            },
            read_to_end(&server),
        )
        .await;
        let () = written;
        assert!(read == data);
    });
}

#[test]
fn aborting_an_accept_loop_closes_its_listener() {
    run(|handle| async move {
        let (listener, address) = listen(&handle);
        let (started, running) = oneshot::channel();
        let task = handle.spawn(async move {
            let mut accept = Box::pin(listener.accept());
            assert!(is_pending(&mut accept).await);
            started.send(()).unwrap();
            accept.await.map(drop)
        });
        running.await.unwrap();
        assert_eq!(handle.registered_fds(), 1);
        task.abort();
        assert!(task.await.is_err(), "cancelled");
        assert_eq!(handle.registered_fds(), 0);
        let error = TcpStream::connect(&handle, address).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    });
}

#[test]
fn a_shutdown_ends_a_pending_accept_outside_the_runtime() {
    let mut runtime = Runtime::new(1).unwrap();
    let handle = runtime.handle();
    let (listener, _) = listen(&handle);
    let mut accept = Box::pin(listener.accept());
    assert!(block_on(is_pending(&mut accept)));
    assert!(runtime.shutdown(LIMIT).is_clean());
    assert!(block_on(accept).is_err());
    assert!(TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 1).is_err());
}

#[test]
fn a_taken_address_is_an_error() {
    run(|handle| async move {
        let (_listener, address) = listen(&handle);
        let error = TcpListener::bind(&handle, address, 8).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::AddrInUse);
    });
}

#[test]
fn the_reactor_counts_its_descriptors_and_wake_ups() {
    run(|handle| async move {
        assert_eq!(handle.registered_fds(), 0);
        let (client, server) = pair(&handle).await;
        assert_eq!(handle.registered_fds(), 2);
        assert!(handle.reactor_wakeups() > 0);
        drop((client, server));
        assert_eq!(handle.registered_fds(), 0);
    });
}

#[test]
fn localhost_resolves() {
    run(|handle| async move {
        let found = lookup_host(&handle, "localhost", 81).await.unwrap();
        assert!(!found.is_empty());
        assert!(found
            .iter()
            .all(|address| address.ip().is_loopback() && address.port() == 81));
        assert!(lookup_host(&handle, "no-such-host.invalid", 81)
            .await
            .is_err());
    });
}
