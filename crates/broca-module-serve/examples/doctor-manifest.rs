fn main() -> std::process::ExitCode {
    // Examples are development-only targets and are excluded from the generator's source scan.
    // Reusing the published CLI keeps the checked-in manifest on exactly the same --check path a
    // release operator runs; no second template comparison implementation can drift from it.
    cortexkit_log_manifest::run_cli()
}
