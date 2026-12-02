//! Every thread and Tokio runtime thread that broca's production code starts must be protected
//! from other programs on Windows by `crate::thread`. The protection does nothing on macOS and
//! Linux, so no behavioural test can catch a thread that skips it; this test reads the source
//! instead. It walks the module tree of every workspace crate the shipping binaries link, skips
//! code compiled only for tests, and fails on any direct thread spawn outside `crate::thread`
//! and on any Tokio runtime builder whose method chain does not register
//! `crate::thread::protect_current_thread_or_exit` as its `on_thread_start` hook.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// The crate that builds the shipping binaries, `ck-broca` and `broca-session`. Production code
/// is this crate plus every workspace crate it links.
const SHIPPING_CRATE: &str = "crates/broca-module-serve";

/// The one file allowed to start threads directly.
const HELPER: &str = "crates/broca-owner-only/src/thread.rs";

/// How production code names the helper's crate in a call.
const HELPER_PATH: &str = "broca_owner_only::";

/// Code that starts a thread or builds a Tokio runtime without going through the helper, or
/// that sets a runtime's thread-start hook. A builder from `RUNTIME_BUILDERS` and a
/// `PROTECTING_HOOK` registration are allowed when they protect the runtime's threads.
const DIRECT_SITES: &[&str] = &[
    "thread::spawn",
    "thread::Builder",
    "thread::scope",
    "spawn_scoped",
    "new_multi_thread",
    "new_current_thread",
    "on_thread_start",
    "tokio::main",
    "Runtime::new",
];

/// The Tokio runtime builder constructors, which pass only when their method chain registers
/// `PROTECTING_HOOK`.
const RUNTIME_BUILDERS: &[&str] = &["new_multi_thread", "new_current_thread"];

/// The one thread-start hook a runtime builder may register, written out with whitespace
/// removed. Tokio keeps only the last hook registered, so any other `on_thread_start` would
/// replace the protection.
const PROTECTING_HOOK: &str =
    "on_thread_start(broca_owner_only::thread::protect_current_thread_or_exit)";

/// Production files whose runtime builders the scan must find, and accept as protected.
const PROTECTED_BUILDERS: &[&str] = &[
    "crates/broca-module-serve/src/main.rs",
    "crates/broca-module-serve/src/bin/broca-session.rs",
    "crates/broca-provider/src/main.rs",
];

#[test]
fn production_threads_and_runtimes_start_through_the_protecting_helper() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root");
    let crates = production_crates(&root);
    for expected in ["broca-session-store", "broca-store", "broca-heap-profile"] {
        assert!(
            crates.contains(&root.join("crates").join(expected)),
            "the dependency walk missed {expected}; found {crates:?}"
        );
    }
    let mut scan = Scan::default();
    for crate_dir in &crates {
        scan.crate_roots(crate_dir);
    }
    let helper = root.join(HELPER);
    // The helper, a module loaded through `#[path]`, and one in a module subdirectory.
    for reached in [
        HELPER,
        "crates/broca-provider/src/transport_websocket_pool.rs",
        "crates/broca-store/src/session_refs/batches.rs",
    ] {
        assert!(
            scan.files.contains(&root.join(reached)),
            "the module walk never reached {reached}"
        );
    }
    let (in_helper, outside): (Vec<_>, Vec<_>) =
        scan.sites.iter().partition(|site| site.file == helper);
    // The helper's own spawns prove the scan recognises the thread patterns it checks.
    assert!(
        in_helper.len() >= 2,
        "the scan found only {in_helper:?} in {HELPER}"
    );
    let listed: Vec<String> = outside
        .iter()
        .map(|site| {
            format!(
                "{}:{}: {}",
                site.file
                    .strip_prefix(&root)
                    .unwrap_or(&site.file)
                    .display(),
                site.line,
                site.text
            )
        })
        .collect();
    assert!(
        listed.is_empty(),
        "these production sites start a thread without broca_owner_only::thread, or build a \
         runtime without registering `.{PROTECTING_HOOK}`, so the thread runs unprotected on \
         Windows:\n{}",
        listed.join("\n")
    );
    // The shipping runtimes prove the scan reaches the builders it accepts.
    for builder in PROTECTED_BUILDERS {
        assert!(
            scan.protected_builders
                .iter()
                .any(|site| site.file == root.join(builder)),
            "the scan found no protected runtime builder in {builder}; found {:?}",
            scan.protected_builders
        );
    }
}

/// Runtime builders shaped like the ones the shipping binaries used before they protected their
/// threads, and like the ones they use now.
#[test]
fn runtime_builders_pass_only_when_their_chain_registers_the_protection() {
    let unprotected = [
        // `#[tokio::main]` builds a runtime with no hook.
        "#[tokio::main]\nasync fn main() {}\n",
        "#[tokio::main(flavor = \"multi_thread\", worker_threads = 2)]\nasync fn main() {}\n",
        // A builder bound to a name and configured without the hook.
        "fn run() {\n    let mut builder = tokio::runtime::Builder::new_multi_thread();\n    \
         builder.enable_all();\n}\n",
        // A chained builder without the hook.
        "fn main() {\n    tokio::runtime::Builder::new_current_thread()\n        .enable_all()\n        \
         .build()\n        .unwrap()\n        .block_on(work())\n}\n",
        // The protection registered in a later statement than the one after the binding.
        "fn run() {\n    let mut builder = tokio::runtime::Builder::new_multi_thread();\n    \
         builder.enable_all();\n    builder.on_thread_start(\
         broca_owner_only::thread::protect_current_thread_or_exit);\n}\n",
        // A hook that is not the helper's protection.
        "fn main() {\n    tokio::runtime::Builder::new_multi_thread()\n        \
         .on_thread_start(protect_current_thread_or_exit)\n        .build();\n}\n",
        // The protection replaced by a later hook.
        "fn main() {\n    tokio::runtime::Builder::new_multi_thread()\n        \
         .on_thread_start(broca_owner_only::thread::protect_current_thread_or_exit)\n        \
         .on_thread_start(other_hook)\n        .build();\n}\n",
        // The protection only inside an argument, not on the builder's own chain.
        "fn main() {\n    tokio::runtime::Builder::new_multi_thread()\n        \
         .build_with(other.on_thread_start(\
         broca_owner_only::thread::protect_current_thread_or_exit));\n}\n",
        "fn main() {\n    tokio::runtime::Runtime::new().unwrap();\n}\n",
    ];
    for source in unprotected {
        let found = classify_source(source);
        assert!(
            !found.direct.is_empty(),
            "accepted an unprotected runtime:\n{source}"
        );
    }
    let protected = [
        // A chained builder, as the `broca-session` and `broca-provider` binaries build theirs.
        "fn main() {\n    tokio::runtime::Builder::new_multi_thread()\n        \
         .on_thread_start(broca_owner_only::thread::protect_current_thread_or_exit)\n        \
         .worker_threads(2)\n        .enable_all()\n        .build()\n        .unwrap()\n        \
         .block_on(work())\n}\n",
        // A builder bound to a name, as `ck-broca` builds its runtime.
        "fn run() {\n    let mut builder = tokio::runtime::Builder::new_multi_thread();\n    \
         builder\n        .on_thread_start(broca_owner_only::thread::protect_current_thread_or_exit)\n        \
         .enable_all();\n    builder.build();\n}\n",
    ];
    for source in protected {
        let found = classify_source(source);
        assert!(
            found.direct.is_empty(),
            "rejected a protected runtime at lines {:?}:\n{source}",
            found.direct
        );
        assert_eq!(found.protected_builders, [1], "{source}");
    }
}

/// `classify` over `source` prepared as the scan prepares a file.
fn classify_source(source: &str) -> Classified {
    let chars: Vec<char> = source.chars().collect();
    let code: String = without_test_items(&code_only(&chars)).iter().collect();
    classify(&code)
}

/// The crate directories under `crates/` that the shipping crate links, itself included,
/// through normal and platform-specific dependencies. Dev- and build-dependencies don't ship.
fn production_crates(root: &Path) -> BTreeSet<PathBuf> {
    let workspace_manifest = read(&root.join("Cargo.toml"));
    let workspace_paths: BTreeMap<String, PathBuf> = dependencies(&workspace_manifest, |header| {
        header == "[workspace.dependencies]"
    })
    .into_iter()
    .filter_map(|(name, spec)| Some((name, root.join(path_in(&spec)?))))
    .collect();
    let mut found = BTreeSet::new();
    let mut pending = vec![root.join(SHIPPING_CRATE)];
    while let Some(dir) = pending.pop() {
        let dir = dir.canonicalize().expect("dependency directory");
        if !dir.starts_with(root.join("crates")) || !found.insert(dir.clone()) {
            continue;
        }
        let manifest = read(&dir.join("Cargo.toml"));
        for (name, spec) in dependencies(&manifest, |header| {
            header == "[dependencies]"
                || (header.starts_with("[target.") && header.ends_with(".dependencies]"))
        }) {
            if let Some(path) = path_in(&spec) {
                pending.push(dir.join(path));
            } else if spec.contains("workspace") {
                if let Some(path) = workspace_paths.get(&name) {
                    pending.push(path.clone());
                }
            }
        }
    }
    found
}

/// `(name, specification)` for each dependency line in the sections `wanted` accepts. A
/// `name.workspace = true` line yields the specification `workspace`.
fn dependencies(manifest: &str, wanted: impl Fn(&str) -> bool) -> Vec<(String, String)> {
    let mut in_section = false;
    let mut found = Vec::new();
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_section = wanted(line);
            continue;
        }
        if !in_section || line.starts_with('#') {
            continue;
        }
        let Some((key, spec)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        match key.strip_suffix(".workspace") {
            Some(name) => found.push((name.to_owned(), "workspace".to_owned())),
            None => found.push((key.to_owned(), spec.trim().to_owned())),
        }
    }
    found
}

/// The `path = "..."` value of an inline dependency table.
fn path_in(spec: &str) -> Option<&str> {
    let after = &spec[spec.find("path")? + "path".len()..];
    let after = after.trim_start().strip_prefix('=')?.trim_start();
    let after = after.strip_prefix('"')?;
    Some(&after[..after.find('"')?])
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[derive(Debug)]
struct Site {
    file: PathBuf,
    line: usize,
    text: String,
}

#[derive(Default)]
struct Scan {
    files: BTreeSet<PathBuf>,
    /// Sites that start a thread or a runtime thread without the protection.
    sites: Vec<Site>,
    /// Runtime builders accepted because their chain registers `PROTECTING_HOOK`.
    protected_builders: Vec<Site>,
}

impl Scan {
    /// Scans the library, the main binary and each `src/bin` binary of one crate.
    fn crate_roots(&mut self, crate_dir: &Path) {
        let src = crate_dir.join("src");
        let mut roots: Vec<PathBuf> = ["lib.rs", "main.rs"]
            .iter()
            .map(|name| src.join(name))
            .filter(|path| path.is_file())
            .collect();
        if let Ok(entries) = std::fs::read_dir(src.join("bin")) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == "rs") {
                    roots.push(path);
                } else if path.join("main.rs").is_file() {
                    roots.push(path.join("main.rs"));
                }
            }
        }
        for root in roots {
            let dir = root.parent().expect("crate root directory").to_path_buf();
            self.file(&root, &dir);
        }
    }

    /// Scans one source file. `child_dir` is where its `mod name;` declarations live.
    fn file(&mut self, path: &Path, child_dir: &Path) {
        let path = path
            .canonicalize()
            .unwrap_or_else(|error| panic!("module file {} is missing: {error}", path.display()));
        let is_test_file = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name == "tests.rs" || name.ends_with("_tests.rs"));
        if is_test_file || !self.files.insert(path.clone()) {
            return;
        }
        let original: Vec<char> = read(&path).chars().collect();
        let code = without_test_items(&code_only(&original));
        let text: String = code.iter().collect();
        let found = classify(&text);
        let site = |index: usize| Site {
            file: path.clone(),
            line: index + 1,
            text: original_line(&original, index),
        };
        self.sites.extend(found.direct.into_iter().map(site));
        self.protected_builders
            .extend(found.protected_builders.into_iter().map(site));
        let file_dir = path.parent().expect("source directory").to_path_buf();
        for module in modules(&code, &original) {
            let mut dir = child_dir.to_path_buf();
            dir.extend(&module.inline_parents);
            match module.path_attribute {
                // A `#[path]` module is read relative to the declaring file's directory (or
                // its inline module's), and its own children sit beside it.
                Some(relative) => {
                    let base = if module.inline_parents.is_empty() {
                        file_dir.clone()
                    } else {
                        dir.clone()
                    };
                    let target = base.join(relative);
                    let target_dir = target.parent().expect("module directory").to_path_buf();
                    self.file(&target, &target_dir);
                }
                None => {
                    let flat = dir.join(format!("{}.rs", module.name));
                    let target = if flat.is_file() {
                        flat
                    } else {
                        dir.join(&module.name).join("mod.rs")
                    };
                    self.file(&target, &dir.join(&module.name));
                }
            }
        }
        for included in includes(&code, &original) {
            self.file(&file_dir.join(&included), &file_dir);
        }
    }
}

/// The 0-based lines of one file's code that start a thread or runtime thread unprotected, and
/// those holding a runtime builder accepted as protected.
#[derive(Debug, Default)]
struct Classified {
    direct: Vec<usize>,
    protected_builders: Vec<usize>,
}

/// Classifies the sites in `text`, a file's code with comments, literals and test-only items
/// blanked.
fn classify(text: &str) -> Classified {
    let mut found = Classified::default();
    let mut line_start = 0;
    for (index, raw) in text.split_inclusive('\n').enumerate() {
        let line = raw.trim_end_matches(['\n', '\r']);
        let mut direct = false;
        for pattern in DIRECT_SITES {
            for (at, _) in line.match_indices(pattern) {
                // A fully qualified call into the helper, such as
                // `broca_owner_only::thread::spawn`, is protected. A helper call through a
                // shorter path, like `thread::spawn` after `use broca_owner_only::thread`, reads
                // the same as the standard library's and counts as direct.
                if line[..at].ends_with(HELPER_PATH) {
                    continue;
                }
                let offset = line_start + at;
                if RUNTIME_BUILDERS.contains(pattern) && builder_registers_protection(text, offset)
                {
                    found.protected_builders.push(index);
                } else if *pattern != "on_thread_start" || !is_protecting_hook(&text[offset..]) {
                    direct = true;
                }
            }
        }
        // `use std::thread::{Builder, spawn}` would hide the call behind a bare name.
        let grouped_import = line.contains("std::thread::{")
            && ["spawn", "Builder", "scope"]
                .iter()
                .any(|name| line.contains(name));
        if direct || grouped_import {
            found.direct.push(index);
        }
        line_start += raw.len();
    }
    found
}

/// Whether the runtime builder constructed at `at` registers `PROTECTING_HOOK` as one of the
/// calls chained onto it in the same statement, or, when that statement binds the builder with
/// `let mut name = ...;`, in a chain on `name` in the statement right after it.
fn builder_registers_protection(text: &str, at: usize) -> bool {
    let end = statement_end(text, at);
    if chain_registers_protection(&squeezed(&text[at..end])) {
        return true;
    }
    let head_start = text[..at].rfind([';', '{', '}']).map_or(0, |i| i + 1);
    let Some(name) = bound_name(&text[head_start..at]) else {
        return false;
    };
    let next = squeezed(&text[end..statement_end(text, end)]);
    next.strip_prefix(name)
        .is_some_and(|chain| chain.starts_with('.') && chain_registers_protection(chain))
}

/// Whether `chain`, with whitespace removed, calls `.{PROTECTING_HOOK}` on its own receiver
/// rather than inside an argument.
fn chain_registers_protection(chain: &str) -> bool {
    let hook = format!(".{PROTECTING_HOOK}");
    let mut depth = 0i32;
    for (i, c) in chain.char_indices() {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            '.' if depth == 0 && chain[i..].starts_with(&hook) => return true,
            _ => {}
        }
    }
    false
}

/// Whether the `on_thread_start` call at the start of `rest` registers exactly the protection.
fn is_protecting_hook(rest: &str) -> bool {
    let call_end = rest.find(')').map_or(rest.len(), |end| end + 1);
    squeezed(&rest[..call_end]) == PROTECTING_HOOK
}

/// The index just past the statement or tail expression that contains `from`: past its `;`, or
/// at the bracket that closes the block or call around it.
fn statement_end(text: &str, from: usize) -> usize {
    let mut depth = 0i32;
    for (i, c) in text[from..].char_indices() {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' if depth == 0 => return from + i,
            ')' | ']' | '}' => depth -= 1,
            ';' if depth == 0 => return from + i + 1,
            _ => {}
        }
    }
    text.len()
}

/// `name` when `head`, the start of a statement, reads `let mut name =`.
fn bound_name(head: &str) -> Option<&str> {
    let rest = head.trim_start().strip_prefix("let")?.trim_start();
    let rest = rest.strip_prefix("mut")?;
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let rest = rest.trim_start();
    let end = rest.find(|c: char| !is_ident(c)).unwrap_or(rest.len());
    let (name, after) = rest.split_at(end);
    (!name.is_empty() && after.trim_start().starts_with('=')).then_some(name)
}

fn squeezed(text: &str) -> String {
    text.chars().filter(|c| !c.is_whitespace()).collect()
}

fn original_line(original: &[char], index: usize) -> String {
    let text: String = original.iter().collect();
    text.lines()
        .nth(index)
        .unwrap_or_default()
        .trim()
        .to_owned()
}

/// A copy of `source` with comments and the contents of string and character literals
/// blanked to spaces, keeping every character's position and every newline.
fn code_only(source: &[char]) -> Vec<char> {
    let n = source.len();
    let mut out = source.to_vec();
    let blank = |out: &mut Vec<char>, from: usize, to: usize| {
        for c in &mut out[from..to.min(n)] {
            if *c != '\n' {
                *c = ' ';
            }
        }
    };
    let at = |i: usize| source.get(i).copied().unwrap_or('\0');
    let mut i = 0;
    while i < n {
        let c = source[i];
        if c == '/' && at(i + 1) == '/' {
            let end = (i..n).find(|&j| source[j] == '\n').unwrap_or(n);
            blank(&mut out, i, end);
            i = end;
        } else if c == '/' && at(i + 1) == '*' {
            let (mut j, mut depth) = (i + 2, 1);
            while j < n && depth > 0 {
                if source[j] == '/' && at(j + 1) == '*' {
                    depth += 1;
                    j += 2;
                } else if source[j] == '*' && at(j + 1) == '/' {
                    depth -= 1;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            blank(&mut out, i, j);
            i = j;
        } else if c == '"' {
            let mut j = i + 1;
            while j < n && source[j] != '"' {
                j += if source[j] == '\\' { 2 } else { 1 };
            }
            blank(&mut out, i + 1, j);
            i = j + 1;
        } else if c == 'r' && starts_token(source, i) && raw_string_start(source, i + 1) {
            let hashes = (i + 1..n).take_while(|&j| source[j] == '#').count();
            let body = i + 2 + hashes;
            let closing: Vec<char> = std::iter::once('"')
                .chain(std::iter::repeat_n('#', hashes))
                .collect();
            let end = (body..n)
                .find(|&j| source[j..].starts_with(&closing))
                .unwrap_or(n);
            blank(&mut out, body, end);
            i = end + closing.len();
        } else if c == '\'' && at(i + 1) == '\\' {
            let end = (i + 3..n).find(|&j| source[j] == '\'').unwrap_or(n);
            blank(&mut out, i + 1, end);
            i = end + 1;
        } else if c == '\'' && at(i + 2) == '\'' {
            blank(&mut out, i + 1, i + 2);
            i += 3;
        } else {
            i += 1;
        }
    }
    out
}

/// Whether the `r` at `i` starts a token, alone or as the `br` of a raw byte string.
fn starts_token(source: &[char], i: usize) -> bool {
    let before = |back: usize| i.checked_sub(back).map_or(' ', |j| source[j]);
    !is_ident(before(1)) || (before(1) == 'b' && !is_ident(before(2)))
}

/// Whether `r` followed by `source[from..]` opens a raw string: hashes, then a quote.
fn raw_string_start(source: &[char], from: usize) -> bool {
    let quote = (from..source.len()).find(|&j| source[j] != '#');
    quote.is_some_and(|j| source[j] == '"')
}

fn is_ident(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// `code` with every item, statement, field or match arm marked `#[cfg(test)]` (or
/// `#[cfg(all(test, ...))]`), and every test function, blanked out. A file whose inner attribute is `#![cfg(test)]` is
/// blanked entirely.
fn without_test_items(code: &[char]) -> Vec<char> {
    let n = code.len();
    let mut out = code.to_vec();
    let mut i = 0;
    while i < n {
        let inner = code[i] == '#' && code.get(i + 1) == Some(&'!');
        let open = if inner { i + 2 } else { i + 1 };
        if code[i] != '#' || code.get(open) != Some(&'[') {
            i += 1;
            continue;
        }
        let close = matching(code, open);
        let attribute: String = code[open + 1..close]
            .iter()
            .filter(|c| !c.is_whitespace())
            .collect();
        if !is_test_cfg(&attribute) {
            i = close + 1;
            continue;
        }
        let end = if inner { n } else { item_end(code, close + 1) };
        for c in &mut out[i..end] {
            if *c != '\n' {
                *c = ' ';
            }
        }
        i = end;
    }
    out
}

fn is_test_cfg(attribute: &str) -> bool {
    // A `#[test]` or `#[tokio::test]` function is compiled only for tests too.
    let test_function =
        attribute == "test" || attribute == "tokio::test" || attribute.starts_with("tokio::test(");
    if attribute == "cfg(test)" || test_function {
        return true;
    }
    let Some(inner) = attribute
        .strip_prefix("cfg(all(")
        .and_then(|rest| rest.strip_suffix("))"))
    else {
        return false;
    };
    let mut depth = 0;
    let mut parts = vec![String::new()];
    for c in inner.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(String::new());
                continue;
            }
            _ => {}
        }
        parts.last_mut().expect("a part").push(c);
    }
    parts.iter().any(|part| part == "test")
}

/// The index just past the item that starts at `from`: its closing `;`, its braced body, or
/// the `,` that ends a field or match arm. An unmatched `}` ends it without being consumed.
fn item_end(code: &[char], from: usize) -> usize {
    let mut depth = 0i32;
    let mut j = from;
    while j < code.len() {
        match code[j] {
            '(' | '[' => depth += 1,
            ')' | ']' => depth -= 1,
            ';' | ',' if depth == 0 => return j + 1,
            '{' if depth == 0 => return matching(code, j) + 1,
            '}' if depth == 0 => return j,
            _ => {}
        }
        j += 1;
    }
    code.len()
}

/// The index of the bracket that closes the one at `open`.
fn matching(code: &[char], open: usize) -> usize {
    let (opening, closing) = match code[open] {
        '[' => ('[', ']'),
        '{' => ('{', '}'),
        other => panic!("not an opening bracket: {other}"),
    };
    let mut depth = 0;
    for (j, &c) in code.iter().enumerate().skip(open) {
        if c == opening {
            depth += 1;
        } else if c == closing {
            depth -= 1;
            if depth == 0 {
                return j;
            }
        }
    }
    code.len().saturating_sub(1)
}

struct Module {
    name: String,
    inline_parents: Vec<String>,
    path_attribute: Option<String>,
}

/// The `mod name;` declarations left in `code`, with the inline modules around each and any
/// `#[path = "..."]` attribute on it. Attribute values are read from `original`, since
/// `code` has its string contents blanked.
fn modules(code: &[char], original: &[char]) -> Vec<Module> {
    let n = code.len();
    let mut found = Vec::new();
    let mut inline: Vec<(String, usize)> = Vec::new();
    let mut depth = 0usize;
    let mut path_attribute: Option<String> = None;
    let mut i = 0;
    while i < n {
        let c = code[i];
        if c == '#' && code.get(i + 1) == Some(&'[') {
            let close = matching(code, i + 1);
            let attribute: String = code[i + 2..close]
                .iter()
                .filter(|c| !c.is_whitespace())
                .collect();
            if attribute.starts_with("path=") {
                path_attribute = Some(string_value(&original[i + 2..close]));
            }
            i = close + 1;
            continue;
        }
        match c {
            '{' => {
                depth += 1;
                path_attribute = None;
            }
            '}' => {
                if inline.last().is_some_and(|(_, open)| *open == depth) {
                    inline.pop();
                }
                depth = depth.saturating_sub(1);
                path_attribute = None;
            }
            ';' => path_attribute = None,
            _ => {}
        }
        if let Some((name, after)) = keyword_then_ident(code, i, "mod") {
            let next = (after..n).find(|&j| !code[j].is_whitespace()).unwrap_or(n);
            match code.get(next) {
                Some(';') => found.push(Module {
                    name,
                    inline_parents: inline.iter().map(|(name, _)| name.clone()).collect(),
                    path_attribute: path_attribute.take(),
                }),
                Some('{') => {
                    depth += 1;
                    inline.push((name, depth));
                    path_attribute = None;
                }
                _ => {}
            }
            i = next + 1;
            continue;
        }
        i += 1;
    }
    found
}

/// The files named by `include!("...")` in `code`.
fn includes(code: &[char], original: &[char]) -> Vec<String> {
    let mut found = Vec::new();
    let mut i = 0;
    while i < code.len() {
        let starts = code[i..].starts_with(&['i', 'n', 'c', 'l', 'u', 'd', 'e', '!'])
            && !is_ident(code.get(i.wrapping_sub(1)).copied().unwrap_or(' '));
        if starts {
            let close = (i..code.len())
                .find(|&j| code[j] == ')')
                .unwrap_or(code.len());
            found.push(string_value(&original[i..close]));
            i = close;
        }
        i += 1;
    }
    found
}

/// The text between the first two double quotes in `chars`.
fn string_value(chars: &[char]) -> String {
    let text: String = chars.iter().collect();
    text.split('"').nth(1).unwrap_or_default().to_owned()
}

/// When `code[i..]` is the keyword `word` followed by an identifier, that identifier and the
/// index after it.
fn keyword_then_ident(code: &[char], i: usize, word: &str) -> Option<(String, usize)> {
    let word: Vec<char> = word.chars().collect();
    if !code[i..].starts_with(&word) || (i > 0 && is_ident(code[i - 1])) {
        return None;
    }
    let mut j = i + word.len();
    if !code.get(j)?.is_whitespace() {
        return None;
    }
    while code.get(j)?.is_whitespace() {
        j += 1;
    }
    let start = j;
    while code.get(j).is_some_and(|&c| is_ident(c)) {
        j += 1;
    }
    (j > start).then(|| (code[start..j].iter().collect(), j))
}
