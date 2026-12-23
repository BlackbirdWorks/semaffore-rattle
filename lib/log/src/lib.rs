//! Log lines for the relay, in the place of `tracing` and `tracing-subscriber` as semaffore sets them up: the same
//! bytes in the JSON and the text format, UTC times with six digits.
//!
//! There is no global logger. A [`Logger`] is a cheap handle that the owner of a task or a struct holds; it carries
//! the sink, the level, the target and any bound fields.

mod format;
mod sink;
mod value;

use std::sync::Arc;
use std::time::SystemTime;

use sr_time::Timestamp;

pub use sink::{Capture, Sink, Stderr, Stdout};
pub use value::{Sensitive, Value};

/// How grave a line is, gravest last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// Detail for a developer.
    Debug,
    /// What happened.
    Info,
    /// Something is wrong and the relay goes on.
    Warn,
    /// Something is broken.
    Error,
}

impl Level {
    fn name(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        }
    }
}

/// The form of a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// One JSON object a line.
    Json,
    /// `time LEVEL target: message name=value`.
    Text,
}

/// The time of a line.
pub type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// A named value of a line.
pub type Field = (&'static str, Value);

#[derive(Clone)]
struct Output {
    format: Format,
    least: Level,
    sink: Arc<dyn Sink>,
    clock: Clock,
}

/// A handle that writes log lines. A clone shares the sink.
#[derive(Clone)]
pub struct Logger {
    output: Option<Output>,
    target: &'static str,
    bound: Arc<Vec<Field>>,
}

impl std::fmt::Debug for Logger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Logger")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

fn now() -> Timestamp {
    Timestamp::from_system_time(SystemTime::now()).unwrap_or(Timestamp::UNIX_EPOCH)
}

impl Logger {
    /// A logger of `least` and graver lines, on the system clock.
    #[must_use]
    pub fn new(format: Format, least: Level, sink: Arc<dyn Sink>) -> Self {
        Self {
            output: Some(Output {
                format,
                least,
                sink,
                clock: Arc::new(now),
            }),
            target: "",
            bound: Arc::new(Vec::new()),
        }
    }

    /// A logger that writes nothing, for an owner that was given none.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            output: None,
            target: "",
            bound: Arc::new(Vec::new()),
        }
    }

    /// The same logger on another clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        if let Some(output) = &mut self.output {
            output.clock = clock;
        }
        self
    }

    /// The same logger naming `target`, the module of the lines.
    #[must_use]
    pub fn at(&self, target: &'static str) -> Self {
        Self {
            target,
            ..self.clone()
        }
    }

    /// The same logger with one more field on every line.
    #[must_use]
    pub fn with(&self, name: &'static str, value: Value) -> Self {
        let mut bound = self.bound.as_ref().clone();
        bound.push((name, value));
        Self {
            bound: Arc::new(bound),
            ..self.clone()
        }
    }

    /// Whether a line of `level` would be written, to skip the work of its fields.
    #[must_use]
    pub fn enabled(&self, level: Level) -> bool {
        self.output
            .as_ref()
            .is_some_and(|output| level >= output.least)
    }

    /// Write one line.
    pub fn log(&self, level: Level, message: &str, fields: &[Field]) {
        let Some(output) = &self.output else {
            return;
        };
        if level < output.least {
            return;
        }
        let record = format::Record {
            time: (output.clock)(),
            level,
            target: self.target,
            message,
            bound: &self.bound,
            fields,
        };
        let line = match output.format {
            Format::Json => format::json(&record),
            Format::Text => format::text(&record),
        };
        output.sink.write(&line);
    }

    /// A [`Level::Debug`] line.
    pub fn debug(&self, message: &str, fields: &[Field]) {
        self.log(Level::Debug, message, fields);
    }

    /// A [`Level::Info`] line.
    pub fn info(&self, message: &str, fields: &[Field]) {
        self.log(Level::Info, message, fields);
    }

    /// A [`Level::Warn`] line.
    pub fn warn(&self, message: &str, fields: &[Field]) {
        self.log(Level::Warn, message, fields);
    }

    /// A [`Level::Error`] line.
    pub fn error(&self, message: &str, fields: &[Field]) {
        self.log(Level::Error, message, fields);
    }
}
