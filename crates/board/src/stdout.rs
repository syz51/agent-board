//! Safe stdout writing for CLI commands.
//!
//! Rust's `print!` and `println!` macros panic when writing to stdout fails with
//! [`io::ErrorKind::BrokenPipe`] (for example when output is piped to `head`, `grep -q`, or
//! `less` and the reader closes the pipe early). Because `board` also hosts long-running
//! server, daemon, and IPC subcommands and forbids `unsafe` code workspace-wide, CLI stdout
//! writes go through this module instead of changing process-wide `SIGPIPE` handling.

use std::io::{self, Write as _};

/// Result of writing to stdout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    /// All bytes were written and flushed.
    Written,
    /// The downstream reader closed stdout early (`io::ErrorKind::BrokenPipe`).
    BrokenPipe,
}

impl WriteOutcome {
    /// Returns `true` when the downstream reader closed stdout early.
    #[must_use]
    pub fn is_broken_pipe(self) -> bool {
        matches!(self, Self::BrokenPipe)
    }
}

/// Runs `write` against `writer`, flushes it, and converts [`io::ErrorKind::BrokenPipe`] into
/// `Ok(WriteOutcome::BrokenPipe)`. Any other I/O error is returned unchanged.
pub fn with_writer<W, F>(writer: &mut W, write: F) -> io::Result<WriteOutcome>
where
    W: io::Write,
    F: FnOnce(&mut W) -> io::Result<()>,
{
    match write(writer).and_then(|()| writer.flush()) {
        Ok(()) => Ok(WriteOutcome::Written),
        Err(err) if err.kind() == io::ErrorKind::BrokenPipe => Ok(WriteOutcome::BrokenPipe),
        Err(err) => Err(err),
    }
}

/// Runs `write` against locked stdout, flushes it, and converts [`io::ErrorKind::BrokenPipe`]
/// into `Ok(WriteOutcome::BrokenPipe)`. Any other I/O error is returned unchanged.
pub fn with_locked<F>(write: F) -> io::Result<WriteOutcome>
where
    F: FnOnce(&mut io::StdoutLock<'_>) -> io::Result<()>,
{
    let mut out = io::stdout().lock();
    with_writer(&mut out, write)
}

/// Writes `bytes` to locked stdout and flushes.
pub fn write_all(bytes: &[u8]) -> io::Result<WriteOutcome> {
    with_locked(|out| out.write_all(bytes))
}

/// Writes `text` (without a trailing newline) to locked stdout and flushes.
pub fn write_str(text: &str) -> io::Result<WriteOutcome> {
    write_all(text.as_bytes())
}

/// Writes `text` followed by a newline (`\n`) to locked stdout and flushes.
pub fn write_line(text: &str) -> io::Result<WriteOutcome> {
    with_locked(|out| {
        out.write_all(text.as_bytes())?;
        out.write_all(b"\n")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ScriptedWriter {
        buf: Vec<u8>,
        write_err_after: Option<(usize, io::ErrorKind)>,
        flush_err: Option<io::ErrorKind>,
        writes_seen: usize,
        flushed: bool,
    }

    impl ScriptedWriter {
        fn new() -> Self {
            Self {
                buf: Vec::new(),
                write_err_after: None,
                flush_err: None,
                writes_seen: 0,
                flushed: false,
            }
        }
    }

    impl io::Write for ScriptedWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.writes_seen += 1;
            if let Some((after, kind)) = self.write_err_after
                && self.writes_seen > after
            {
                return Err(io::Error::new(kind, "injected write error"));
            }
            self.buf.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flushed = true;
            if let Some(kind) = self.flush_err {
                return Err(io::Error::new(kind, "injected flush error"));
            }
            Ok(())
        }
    }

    #[test]
    fn writes_and_flushes_cleanly() {
        let mut w = ScriptedWriter::new();
        let outcome = with_writer(&mut w, |out| writeln!(out, "hello")).unwrap();
        assert_eq!(outcome, WriteOutcome::Written);
        assert!(!outcome.is_broken_pipe());
        assert_eq!(w.buf, b"hello\n");
        assert!(w.flushed);
    }

    #[test]
    fn treats_broken_pipe_on_write_as_clean_early_stop() {
        let mut w = ScriptedWriter::new();
        w.write_err_after = Some((0, io::ErrorKind::BrokenPipe));
        let outcome = with_writer(&mut w, |out| {
            writeln!(out, "first")?;
            writeln!(out, "second")
        })
        .unwrap();
        assert_eq!(outcome, WriteOutcome::BrokenPipe);
        assert!(outcome.is_broken_pipe());
        assert_eq!(w.writes_seen, 1);
    }

    #[test]
    fn treats_broken_pipe_on_flush_as_clean_early_stop() {
        let mut w = ScriptedWriter::new();
        w.flush_err = Some(io::ErrorKind::BrokenPipe);
        let outcome = with_writer(&mut w, |out| out.write_all(b"buffered")).unwrap();
        assert_eq!(outcome, WriteOutcome::BrokenPipe);
        assert!(w.flushed);
    }

    #[test]
    fn propagates_non_broken_pipe_write_errors() {
        let mut w = ScriptedWriter::new();
        w.write_err_after = Some((0, io::ErrorKind::PermissionDenied));
        let err = with_writer(&mut w, |out| out.write_all(b"hello")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn propagates_non_broken_pipe_flush_errors() {
        let mut w = ScriptedWriter::new();
        w.flush_err = Some(io::ErrorKind::Other);
        let err = with_writer(&mut w, |out| out.write_all(b"hello")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }
}
