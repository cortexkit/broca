use cortexkit_windows_program_info::{embed, module_name, Program};

/// Windows shows a person the name that stands inside a program's file, for example in the Task
/// Manager and in the firewall's question. On other systems this does nothing.
fn main() {
    for (file, description) in [
        ("ck-broca", module_name("broca")),
        ("broca-session", "Model Runner Sessions"),
    ] {
        embed(&Program {
            file,
            description,
            version: env!("CARGO_PKG_VERSION"),
        });
    }
}
