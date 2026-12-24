//! Sealed archives that two programs check each other with.
//!
//! An archive is a chat's older messages in this crate's storage format, written by one program
//! and read by another. Both use this library, but each with its own version and its own code
//! around it. So each writes a sample, and the other one reads it:
//!
//! ```text
//! cargo run -p broca-session-store --example sealed-archive -- write <folder>
//! cargo run -p broca-session-store --example sealed-archive -- check <folder>
//! ```
//!
//! `write` stores four archives in `<folder>`, and `manifest.json` beside them, which says what a
//! reader must find (see `sample/manifest.rs` for its form): a plain and an encrypted one,
//! `left-out`, whose replies show thinking that was never part of them, and `joined-sends`, whose
//! messages hold several sends each. Only a library that knows `sealed-import/v2` opens the last two. `write <folder> <archive>` stores one of them alone. `check`
//! reads the archives of any such folder, whoever wrote it, and compares every message with the
//! manifest. It writes nothing. It ends with exit code 1 and the first difference it finds.
//!
//! Everything in a sample is made up, the keys too.

use std::path::Path;
use std::process::ExitCode;

mod sample;

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let done = match arguments[..] {
        ["write", folder] => sample::write(Path::new(folder), None),
        ["write", folder, archive] => sample::write(Path::new(folder), Some(archive)),
        ["check", folder] => sample::check(Path::new(folder)),
        _ => {
            eprintln!("usage: sealed-archive write <folder> [<archive>] | check <folder>");
            return ExitCode::from(2);
        }
    };
    match done {
        Ok(said) => {
            println!("{said}");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("{reason}");
            ExitCode::FAILURE
        }
    }
}
