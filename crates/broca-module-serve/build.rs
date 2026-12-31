use cortexkit_windows_program_info::{embed, module_name, Program};

/// Windows shows a person the name that stands inside a program's file, for example in the Task
/// Manager and in the firewall's question. On other systems this does nothing.
fn main() {
    println!("cargo::rustc-check-cfg=cfg(spend_wait_trial_programs)");
    println!("cargo::rerun-if-env-changed=SPEND_WAIT_TRIAL_PROGRAMS");
    if std::env::var_os("SPEND_WAIT_TRIAL_PROGRAMS").is_some() {
        println!("cargo::rustc-cfg=spend_wait_trial_programs");
    }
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
