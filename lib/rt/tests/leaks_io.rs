#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

//! Alone in its binary: it counts the descriptors and threads of the process.

use std::time::{Duration, Instant};

use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{block_on, join2, oneshot, JoinSet, Runtime};

fn fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

#[test]
fn a_shutdown_leaves_no_descriptor_thread_or_task() {
    let before = (fds(), threads());
    for _ in 0..10 {
        let mut runtime = Runtime::new(4).unwrap();
        let handle = runtime.handle();
        let listener = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
        let address = listener.local_addr().unwrap();
        let (ready, parked) = oneshot::channel();
        let server = handle.clone();
        // every connection is left open, with both ends waiting to read, and the listener in accept
        let _task = runtime.spawn(async move {
            let mut tasks = JoinSet::new(&server);
            for _ in 0..50 {
                let (client, accepted) =
                    join2(TcpStream::connect(&server, address), listener.accept()).await;
                for stream in [client.unwrap(), accepted.unwrap().0] {
                    tasks.spawn(async move {
                        let mut byte = [0];
                        stream.read(&mut byte).await.map(drop)
                    });
                }
            }
            ready.send(()).unwrap();
            listener.accept().await.map(drop)
        });
        block_on(parked).unwrap();
        assert_eq!(handle.registered_fds(), 101);
        assert!(runtime.shutdown(Duration::from_secs(600)).is_clean());
        assert_eq!(runtime.alive_tasks(), 0);
        assert_eq!(handle.registered_fds(), 0);
        // the kernel takes a joined thread out of `/proc` a moment after the join returns
        let limit = Instant::now() + Duration::from_secs(60);
        while threads() != before.1 {
            assert!(Instant::now() < limit, "{} threads", threads());
            std::thread::yield_now();
        }
        assert_eq!(fds(), before.0);
    }
}
