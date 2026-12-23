//! What the malloc setting changes, in a process of its own: it holds for the whole process, and
//! resident memory is the process's too.
#![cfg(all(target_os = "linux", target_env = "gnu"))]

use broca_memory_relief::{map_large_buffers, process_memory};

const BUFFER: usize = 8 * 1024 * 1024;

fn resident() -> u64 {
    process_memory().unwrap().footprint_bytes
}

/// By itself, glibc raises its mapping threshold when the first of these buffers is freed. It
/// then takes the next ones from the heap and keeps them there.
#[test]
fn a_freed_large_buffer_leaves_nothing_resident() {
    assert!(map_large_buffers());
    let before = resident();
    for _ in 0..3 {
        drop(std::hint::black_box(vec![1u8; BUFFER]));
    }
    let kept = resident().saturating_sub(before);
    assert!(kept < BUFFER as u64 / 2, "{kept} bytes are still resident");
}
