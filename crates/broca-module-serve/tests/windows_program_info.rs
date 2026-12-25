#![cfg(windows)]

use cortexkit_windows_program_info::{check_program, module_name, Program};

#[test]
fn windows_shows_the_programs_names_version_and_icon() {
    for (path, file, description) in [
        (
            env!("CARGO_BIN_EXE_ck-broca"),
            "ck-broca",
            module_name("broca"),
        ),
        (
            env!("CARGO_BIN_EXE_broca-session"),
            "broca-session",
            "Model Runner Sessions",
        ),
    ] {
        let program = Program {
            file,
            description,
            version: env!("CARGO_PKG_VERSION"),
        };
        check_program(path.as_ref(), &program).unwrap_or_else(|wrong| panic!("{wrong}"));
    }
}
