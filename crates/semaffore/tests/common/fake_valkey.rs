//! A scripted in-process Valkey server, cut down from the one of the valkey crate's tests.
// TODO(sr-testhelpers): move
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use sr_resp::{Decoder, Limits, Value};
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{Handle, JoinHandle, JoinSet};

type Script = dyn Fn(usize, &[String]) -> Option<String> + Send + Sync;

pub struct Fake {
    pub address: SocketAddr,
    commands: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Fake {
    /// A server that answers the words of each command, of the connection of that number, as `script` says; `None`
    /// is no answer at all.
    pub fn start(
        handle: &Handle,
        script: impl Fn(usize, &[String]) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
        let address = listener.local_addr().unwrap();
        let commands = Arc::default();
        let task = handle.spawn(accept(
            handle.clone(),
            listener,
            Arc::clone(&commands),
            Arc::new(script),
        ));
        Self {
            address,
            commands,
            task,
        }
    }

    /// Every command so far, words joined by a space.
    pub fn commands(&self) -> Vec<String> {
        self.commands
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Closes the listener and every connection.
    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

async fn accept(
    handle: Handle,
    listener: TcpListener,
    commands: Arc<Mutex<Vec<String>>>,
    script: Arc<Script>,
) {
    let mut connections = JoinSet::new(&handle);
    let mut number = 0_usize;
    while let Ok((stream, _)) = listener.accept().await {
        connections.spawn(serve(
            stream,
            number,
            Arc::clone(&commands),
            Arc::clone(&script),
        ));
        number += 1;
    }
}

async fn serve(
    stream: TcpStream,
    number: usize,
    commands: Arc<Mutex<Vec<String>>>,
    script: Arc<Script>,
) {
    let mut decoder = Decoder::new(Limits::default());
    let mut buffer = vec![0_u8; 4096];
    while let Ok(length @ 1..) = stream.read(&mut buffer).await {
        decoder.feed(buffer.get(..length).unwrap_or_default());
        while let Ok(Some(Value::Array(parts))) = decoder.next_value() {
            let words: Vec<String> = parts
                .iter()
                .map(|part| match part {
                    Value::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                    other => format!("{other:?}"),
                })
                .collect();
            commands
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(words.join(" "));
            if let Some(reply) = script(number, &words) {
                if stream.write_all(reply.as_bytes()).await.is_err() {
                    return;
                }
            }
        }
    }
}
