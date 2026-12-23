//! What tokio, `tracing` and the process gave semaffore without being asked, handed in as values: the runtime, the
//! clock, the log sink, the AWS environment and the signals.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use sr_awscreds::Environment;
use sr_log::{Logger, Sink};
use sr_rt::{mpsc, Handle, Timer};

/// What the signals of the process are fed into. The binary sends; a test can send without a signal.
pub struct Signals {
    /// One message for each SIGHUP.
    pub hangups: mpsc::Receiver<()>,
    /// One message for each SIGTERM or SIGINT.
    pub stops: mpsc::Receiver<()>,
    /// Set once the relay listens for the stop signals; before that they keep their usual effect.
    pub armed: Arc<AtomicBool>,
}

impl Signals {
    /// Signals with their senders: `(signals, hangup, stop)`.
    #[must_use]
    pub fn channel() -> (Self, mpsc::Sender<()>, mpsc::Sender<()>) {
        let (hangup, hangups) = mpsc::channel(1);
        let (stop, stops) = mpsc::channel(2);
        let signals = Self {
            hangups,
            stops,
            armed: Arc::new(AtomicBool::new(false)),
        };
        (signals, hangup, stop)
    }

    pub(crate) fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }
}

/// What a run of the relay runs on.
pub struct Host {
    /// Spawns the tasks of the relay.
    pub handle: Handle,
    /// Every wait of the relay is made on it.
    pub timer: Arc<dyn Timer>,
    /// Where the log lines go.
    pub sink: Arc<dyn Sink>,
    /// The logger, set once the bootstrap file is read (empty when the file is refused).
    pub log: Arc<OnceLock<Logger>>,
    /// The environment that the default AWS credential chain reads.
    pub aws: Arc<dyn Environment>,
    /// The signals; none: no reload and no stop by signal.
    pub signals: Option<Signals>,
}
