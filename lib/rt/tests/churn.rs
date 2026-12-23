#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

//! Alone in its binary: it counts the descriptors of the process.

use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{block_on, join2, Runtime};

fn fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

#[test]
fn twenty_thousand_connections_leave_no_descriptor() {
    let runtime = Runtime::new(4).unwrap();
    let handle = runtime.handle();
    let listener = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
    let address = listener.local_addr().unwrap();
    let server = handle.clone();
    let task = runtime.spawn(async move {
        let before = fds();
        for round in 0..20_000 {
            let (client, accepted) =
                join2(TcpStream::connect(&server, address), listener.accept()).await;
            let (client, accepted) = (client.unwrap(), accepted.unwrap().0);
            // the server closes first, so the client's port is free to use again
            drop(accepted);
            let mut byte = [0];
            assert_eq!(client.read(&mut byte).await.unwrap(), 0, "{round}");
            drop(client);
            assert_eq!(server.registered_fds(), 1, "{round}");
        }
        assert_eq!(fds(), before);
    });
    block_on(task).unwrap();
}
