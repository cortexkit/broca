use std::fmt;
use std::io::{self, Write};

use cortexkit_cli_output::{errln, Report};

use super::{Args, Cmd};

enum Stdout {
    Report(Report<io::Stdout>),
    Required(io::Stdout),
}

/// A failed output write must fail the CLI, not stop the work producing it. Keep the first
/// delivery error, skip subsequent writes, and report it alongside the command's own status.
pub(super) struct Output {
    pub(super) json: bool,
    stdout: Stdout,
    failure: Option<String>,
}

impl Output {
    pub(super) fn for_args(args: &Args) -> Self {
        let report = !args.json_events
            && matches!(
                args.cmd,
                Cmd::Status { raw: false, .. }
                    | Cmd::Result { raw: false, .. }
                    | Cmd::Read { .. }
                    | Cmd::Memory
                    | Cmd::CredentialAudit { .. }
            );
        let stdout = if report {
            Stdout::Report(Report::new(io::stdout()))
        } else {
            Stdout::Required(io::stdout())
        };
        Self {
            json: args.json_events,
            stdout,
            failure: None,
        }
    }

    pub(super) fn failed(&self) -> bool {
        self.failure.is_some()
    }

    pub(super) fn record<T>(&mut self, result: Result<T, String>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.failure.get_or_insert(error);
                None
            }
        }
    }

    pub(super) fn print(&mut self, args: fmt::Arguments<'_>) {
        if self.failed() {
            return;
        }
        let writer: &mut dyn Write = match &mut self.stdout {
            Stdout::Report(writer) => writer,
            Stdout::Required(writer) => writer,
        };
        if let Err(error) = writer.write_fmt(args).and_then(|()| writer.flush()) {
            self.failure = Some(error.to_string());
        }
    }

    pub(super) fn line(&mut self, line: &str) {
        self.print(format_args!("{line}\n"));
    }

    pub(super) fn event(&mut self, object: &serde_json::Value, human: impl FnOnce() -> String) {
        if !self.failed() {
            super::emit_to(self.json, object, human, &mut |line| self.line(&line));
        }
    }

    pub(super) fn finish(self, code: i32) -> i32 {
        delivery_exit(code, self.failure)
    }
}

pub(super) fn clap_exit(error: clap::Error) -> i32 {
    let code = error.exit_code();
    // Let Clap keep its option-specific rendering and color detection. Its ordinary errors are
    // already failing and use best-effort stderr; only help and version write to stdout.
    let result = error.print();
    if error.use_stderr() {
        return code;
    }
    let failure = result
        .and_then(|()| io::stdout().flush())
        .err()
        .filter(|error| error.kind() != io::ErrorKind::BrokenPipe)
        .map(|error| error.to_string());
    delivery_exit(code, failure)
}

fn delivery_exit(code: i32, failure: Option<String>) -> i32 {
    if let Some(error) = failure {
        errln!("The output could not be written: {error}");
        if code == 0 {
            return 1;
        }
    }
    code
}
