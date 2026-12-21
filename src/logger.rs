use std::fmt;
use std::sync::Arc;

/// Logging verbosity level. Lower values are more verbose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum LogLevel {
    /// Logs all messages.
    Debug = 2,
    /// Logs a small number of informational messages (default).
    #[default]
    Info = 3,
    /// Only logs messages that indicate a potential problem.
    Warn = 4,
    /// Logs nothing.
    Silent = 10,
}

type Sink = Arc<dyn Fn(&str) + Send + Sync>;

/// A logger that filters by [`LogLevel`]. Prints to stdout unless a custom
/// sink is given.
#[derive(Clone)]
pub struct Logger {
    level: LogLevel,
    sink: Sink,
}

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Logger")
            .field("level", &self.level)
            .finish()
    }
}

impl Logger {
    /// A logger that prints messages at `level` or above to stdout.
    pub fn new(level: LogLevel) -> Self {
        Self::with_sink(level, |line| println!("{line}"))
    }

    /// A logger that passes messages at `level` or above to `sink`, e.g. to
    /// forward them to `tracing`/`log` or capture them in tests.
    pub fn with_sink(level: LogLevel, sink: impl Fn(&str) + Send + Sync + 'static) -> Self {
        Logger {
            level,
            sink: Arc::new(sink),
        }
    }

    /// The configured level.
    pub fn level(&self) -> LogLevel {
        self.level
    }

    /// Logs a debug message.
    pub fn debug(&self, msg: impl fmt::Display) {
        if self.level <= LogLevel::Debug {
            (self.sink)(&format!("[memongo] [DEBUG] {msg}"));
        }
    }

    /// Logs an informational message.
    pub fn info(&self, msg: impl fmt::Display) {
        if self.level <= LogLevel::Info {
            (self.sink)(&format!("[memongo] [INFO]  {msg}"));
        }
    }

    /// Logs a warning.
    pub fn warn(&self, msg: impl fmt::Display) {
        if self.level <= LogLevel::Warn {
            (self.sink)(&format!("[memongo] [WARN]  {msg}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn capture(level: LogLevel) -> (Logger, Arc<Mutex<Vec<String>>>) {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let b = buf.clone();
        (
            Logger::with_sink(level, move |l| b.lock().unwrap().push(l.to_string())),
            buf,
        )
    }

    #[test]
    fn filters_by_level() {
        let (l, buf) = capture(LogLevel::Warn);
        l.debug("d");
        l.info("i");
        l.warn("w");
        assert_eq!(*buf.lock().unwrap(), vec!["[memongo] [WARN]  w"]);
    }

    #[test]
    fn debug_logs_everything() {
        let (l, buf) = capture(LogLevel::Debug);
        l.debug("d");
        l.info("i");
        l.warn("w");
        assert_eq!(buf.lock().unwrap().len(), 3);
    }

    #[test]
    fn silent_logs_nothing() {
        let (l, buf) = capture(LogLevel::Silent);
        l.warn("w");
        assert!(buf.lock().unwrap().is_empty());
    }
}
