//! A scripted server that stands in for S3 and records what it was asked, and the source under test.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;

use sr_awscreds::{Context, ProcessEnv, RuntimeFiles, SystemClock};
use sr_config::{Bootstrap, Connection, S3Connection};
use sr_httpclient::HttpClient;
use sr_rt::{ManualTimer, Runtime};
use sr_s3::{client_config, S3BuildError, S3Source};
use sr_tls::RustlsClient;

/// Static credentials from a variable; any value, since no server here checks a signature.
pub const STATIC: &str =
    "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ANY}\n      \
    secretAccessKey: {fromEnv: ANY}\n";

/// Answers one request per step with the raw bytes of the step, then closes the connection.
pub fn server(steps: Vec<Vec<u8>>) -> (String, Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for answer in steps {
            let (mut stream, _) = listener.accept().expect("accept");
            // a row that looks at no request has let go of the receiver
            drop(sender.send(request_of(&mut stream)));
            // a client that refuses an object hangs up before the whole answer is out
            drop(stream.write_all(&answer));
            drop(stream.shutdown(Shutdown::Write));
            // closing with unread bytes would reset the connection under the client
            drop(stream.read(&mut [0; 64]));
        }
    });
    (format!("http://{address}"), requests)
}

fn request_of(stream: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let read = stream.read(&mut chunk).expect("read");
        assert!(read > 0, "the request ended early");
        request.extend_from_slice(&chunk[..read]);
    }
    String::from_utf8_lossy(&request).into_owned()
}

/// An answer that says how long its body is.
pub fn answer(status: u16, headers: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// The `s3` connection `store` of a bootstrap whose connection has `settings` besides its bucket and endpoint.
pub fn connection(endpoint: &str, settings: &str) -> S3Connection {
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
         endpoint: {endpoint}\n    pathStyle: true\n{settings}\
         flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).expect("bootstrap");
    let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
        panic!("no S3 connection");
    };
    s3.clone()
}

pub struct World {
    pub rt: Runtime,
    pub timer: Arc<ManualTimer>,
}

impl World {
    pub fn new() -> Self {
        Self {
            rt: Runtime::new(2).expect("runtime"),
            timer: Arc::new(ManualTimer::new()),
        }
    }

    pub fn context(&self, connection: &S3Connection) -> Context {
        let handle = self.rt.handle();
        let http: HttpClient<RustlsClient> = HttpClient::new(
            handle.clone(),
            self.timer.clone(),
            None,
            client_config(connection),
        );
        Context {
            env: Arc::new(ProcessEnv),
            files: Arc::new(RuntimeFiles(handle)),
            http: Arc::new(http),
            timer: self.timer.clone(),
            clock: Arc::new(SystemClock),
            // no wait between two attempts: the manual clock never has to be moved for one
            jitter: Arc::new(|| 0.0),
            region: String::new(),
        }
    }

    pub fn connect(&self, connection: &S3Connection) -> Result<S3Source, S3BuildError> {
        let var = |_: &str| Some("any".to_owned());
        self.rt.block_on(S3Source::connect(
            "store",
            connection,
            &var,
            &self.rt.handle(),
            self.context(connection),
        ))
    }

    pub fn source(&self, endpoint: &str, settings: &str) -> S3Source {
        self.connect(&connection(endpoint, settings))
            .expect("source")
    }
}
