use std::io::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

/// Where lines go.
pub trait Sink: Send + Sync {
    /// Take one line, which has no newline of its own. A sink that cannot write drops the line.
    fn write(&self, line: &str);
}

/// The standard output, one write a line so that lines of two threads do not mix.
#[derive(Debug, Clone, Copy)]
pub struct Stdout;

/// The standard error, one write a line.
#[derive(Debug, Clone, Copy)]
pub struct Stderr;

impl Sink for Stdout {
    fn write(&self, line: &str) {
        let mut out = std::io::stdout().lock();
        let _ = out.write_all(format!("{line}\n").as_bytes());
        let _ = out.flush();
    }
}

impl Sink for Stderr {
    fn write(&self, line: &str) {
        let _ = std::io::stderr()
            .lock()
            .write_all(format!("{line}\n").as_bytes());
    }
}

/// Keeps the lines in memory, for a test. Clones share them.
#[derive(Debug, Clone, Default)]
pub struct Capture(Arc<Mutex<String>>);

impl Capture {
    /// Everything written so far.
    #[must_use]
    pub fn text(&self) -> String {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// How many lines contain `needle`.
    #[must_use]
    pub fn lines_with(&self, needle: &str) -> usize {
        self.text()
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }
}

impl Sink for Capture {
    fn write(&self, line: &str) {
        let mut text = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        text.push_str(line);
        text.push('\n');
    }
}
