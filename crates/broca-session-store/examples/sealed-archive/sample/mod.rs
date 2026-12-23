//! Writing and checking a sample. The example's command line and the crate's test share it.

pub mod check;
pub mod manifest;
pub mod source;
pub mod write;

pub use check::check;
pub use write::write;
