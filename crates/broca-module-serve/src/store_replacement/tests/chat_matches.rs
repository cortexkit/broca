use super::*;
use broca_core::{SessionInventory, SessionRefResolver};
use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_session_store::codec::ByteBuf;
use broca_session_store::head::{Head, Residence, WrappedKey};
use broca_session_store::keys::wrap;
use broca_session_store::synthetic::{self, Shape};
use broca_store::SqliteStore;

const IN_USE: CheckError = CheckError::Refused(ADDRESS_IN_USE);
const HERE_UNREADABLE: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
#[cfg(unix)]
const NO_DESTINATION: CheckError = CheckError::Refused(codes::NO_DESTINATION);
const RUN: &str = "matches-run";

fn durable(rig: &Rig) -> PathBuf {
    StorageClass::Durable.store_root(&rig.state)
}

fn head_file(root: &Path, addr: &SessionAddr) -> PathBuf {
    root.join("heads").join(&addr.0).join("head")
}

fn write(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn install_head(rig: &Rig, class: StorageClass, addr: &SessionAddr) -> PathBuf {
    let path = head_file(&class.store_root(&rig.state), addr);
    write(&path, fs::read(head_file(&rig.entry, addr)).unwrap());
    path
}

fn keep_current(path: &Path) -> PathBuf {
    let original = fs::read(path).unwrap();
    let version = u64::from_le_bytes(original[..8].try_into().unwrap());
    let kept = path.parent().unwrap().join("v").join(version.to_string());
    write(&kept, original);
    kept
}

fn edit_head(path: &Path, edit: impl FnOnce(&mut Head, &mut DataKey)) {
    let original = fs::read(path).unwrap();
    let (mut value, mut key) =
        head::open(&original[8..], &DeploymentKey::new(12, &[8; 32])).unwrap();
    edit(&mut value, &mut key);
    let mut bytes = original[..8].to_vec();
    bytes.extend(head::seal(&value, &key));
    fs::write(path, bytes).unwrap();
}

fn wrappers(head: &mut Head, key: &DataKey, ids: &[u16]) {
    head.keys = ids
        .iter()
        .map(|&id| WrappedKey {
            id: key.id,
            deployment: id,
            wrapped: ByteBuf(
                wrap(&DeploymentKey::new(id, &[8; 32]), &head.session_id, key).unwrap(),
            ),
        })
        .collect();
}

fn bind(triple: &SessionTriple) -> BindIdentity {
    BindIdentity::new(&triple.project_root, &triple.harness, &triple.session)
}

async fn create(root: &Path, bind: &BindIdentity, cipher: Cipher) -> SessionAddr {
    let addr = SessionAddr(broca_core::session_addr(bind));
    Session::create(
        LocalBackend::new(root),
        addr.clone(),
        broca_module::store_open::triple(bind),
        &DeploymentKey::new(12, &[8; 32]).creating(cipher),
        false,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    addr
}

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Dir,
    File(Vec<u8>),
    Link(PathBuf),
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    fn visit(root: &Path, dir: &Path, entries: &mut BTreeMap<PathBuf, Entry>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let value = if kind.is_symlink() {
                Entry::Link(fs::read_link(&path).unwrap())
            } else if kind.is_dir() {
                visit(root, &path, entries);
                Entry::Dir
            } else {
                Entry::File(fs::read(&path).unwrap())
            };
            entries.insert(path.strip_prefix(root).unwrap().to_owned(), value);
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

fn inspect(
    rig: &Rig,
    lock: &StateRootLock,
    scope: IndexScope<'_>,
) -> CheckResult<ChatMatchInspection> {
    let before = snapshot(&rig.base);
    let result = inspect_chat_matches(lock, &rig.entry, Some(SESSIONS_FORMAT), scope);
    assert_eq!(snapshot(&rig.base), before);
    result
}

fn expect_one(rig: &Rig, lock: &StateRootLock, addr: &SessionAddr, status: ChatMatch) {
    assert_eq!(
        inspect(rig, lock, IndexScope::Preview),
        Ok(ChatMatchInspection {
            addresses: vec![(addr.clone(), status)],
            keys: KeyRequirements::new(),
        })
    );
}

#[tokio::test]
async fn matching_lineage_with_missing_lagging_and_exact_index_never_passes_strict_check() {
    let rig = Rig::new();
    let (addr, triple) = rig.create("lineage", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::New);
    let path = install_head(&rig, StorageClass::Durable, &addr);
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
    fs::remove_dir_all(path.parent().unwrap()).unwrap();

    let db = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let bind = bind(&triple);
    let reference = broca_core::agent_session_ref(&bind);
    let refs = db.resolve_refs(&[&reference]).unwrap();
    assert!(refs.complete && refs.sessions.is_empty());
    drop(db);
    expect_one(&rig, &lock, &addr, ChatMatch::New);
    install_head(&rig, StorageClass::Durable, &addr);
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);

    let db = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    db.resolve_session_address(&bind, Some(&bind.project_root), None)
        .unwrap();
    drop(db);
    let before = snapshot(&rig.base);
    let preview = inspect(&rig, &lock, IndexScope::Preview).unwrap();
    assert_eq!(
        preview.addresses,
        [(addr.clone(), ChatMatch::ProvisionalMatch)]
    );
    assert!(preview.keys.is_empty());
    assert_eq!(
        check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview),
        Err(IN_USE)
    );
    assert_eq!(snapshot(&rig.base), before);
    assert_eq!(
        inspect(&rig, &lock, IndexScope::MatchedRun(RUN)),
        Err(HERE_UNREADABLE)
    );
    evidence::Evidence::new(&lock, RUN)
        .unwrap()
        .ensure_sentinel()
        .unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::MatchedRun(RUN)),
        Ok(preview)
    );
    assert_eq!(
        inspect(&rig, &lock, IndexScope::MatchedRun("other-run")),
        Err(HERE_UNREADABLE)
    );
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(HERE_UNREADABLE)
    );

    fs::remove_dir_all(durable(&rig)).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::MatchedRun(RUN)),
        Err(IN_USE)
    );
}

#[tokio::test]
async fn conflicting_index_row_blocks_a_match_and_a_free_address() {
    let rig = Rig::new();
    let (addr, triple) = rig.create("reserved", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let db = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let other = BindIdentity::new("/another-project", &triple.harness, &triple.session);
    db.resolve_session_address(&other, Some(&other.project_root), None)
        .unwrap();
    drop(db);
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    install_head(&rig, StorageClass::Durable, &addr);
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
}

#[tokio::test]
async fn only_local_heads_with_the_same_physical_identity_and_cipher_match() {
    let rig = Rig::new();
    let (addr, _) = rig.create("identity", Cipher::None).await;
    let incoming = head_file(&rig.entry, &addr);
    edit_head(&incoming, |h, _| {
        h.history_identity = Some(h.incarnation);
        h.history_identity.as_mut().unwrap().0[0] ^= 0x80;
        h.features.push(REPLACED_HISTORY_FEATURE.into());
    });
    let local = install_head(&rig, StorageClass::Durable, &addr);
    let original = fs::read(&local).unwrap();
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);

    type Edit = fn(&mut Head, &mut DataKey);
    let changes: [(&str, Edit); 5] = [
        ("session ID", |h, _| h.session_id.0[0] ^= 1),
        (
            "physical incarnation, with the same served identity",
            |h, _| h.incarnation.0[0] ^= 1,
        ),
        ("spelling of the stored root", |h, _| {
            h.triple.project_root.push('/')
        }),
        ("cipher", |h, key| {
            h.cipher = None;
            *key = DataKey::generate(1);
            wrappers(h, key, &[12]);
        }),
        ("local residence", |h, _| {
            h.residence = Residence::Moving("cut".into())
        }),
    ];
    for (field, edit) in changes {
        edit_head(&local, edit);
        assert_eq!(
            inspect(&rig, &lock, IndexScope::Preview),
            Err(IN_USE),
            "{field}"
        );
        fs::write(&local, &original).unwrap();
    }
    edit_head(&local, |h, _| {
        h.history_identity.as_mut().unwrap().0[0] ^= 1
    });
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
    fs::write(&local, &original).unwrap();
    edit_head(&incoming, |h, _| {
        h.residence = Residence::Moving("cut".into())
    });
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    fs::remove_dir_all(durable(&rig)).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::New);
    assert_eq!(
        check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview),
        Ok(vec![addr])
    );
}

#[tokio::test]
async fn changed_local_messages_do_not_change_a_match() {
    let rig = Rig::new();
    let (addr, triple) = rig.create("diverged", Cipher::None).await;
    for (relative, bytes) in tree(&rig.entry) {
        let path = durable(&rig).join(relative);
        match bytes {
            Some(bytes) => write(&path, bytes),
            None => fs::create_dir_all(&path).unwrap(),
        }
    }
    let mut local = Session::load(
        LocalBackend::for_state_root(durable(&rig), &rig.state),
        addr.clone(),
        &triple,
        &DeploymentKey::unloaded(None),
    )
    .await
    .unwrap();
    let written = synthetic::write(&mut local, &Shape::production(4))
        .await
        .unwrap();
    assert!(written.messages > 0);
    local.close().await.unwrap();
    assert_ne!(tree(&durable(&rig)), tree(&rig.entry));
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
}

#[tokio::test]
async fn a_mixed_batch_keeps_separate_keys_and_refuses_as_a_whole() {
    let rig = Rig::new();
    let (matched, _) = rig.create("matched", Cipher::XChaCha20Poly1305).await;
    let (new, _) = rig.create("new", Cipher::XChaCha20Poly1305).await;
    let (coalesced, _) = rig.create("also-new", Cipher::XChaCha20Poly1305).await;
    let (conflicting, _) = rig.create("plain", Cipher::None).await;
    let local = install_head(&rig, StorageClass::Durable, &matched);
    edit_head(&local, |h, k| wrappers(h, k, &[31, 12]));
    edit_head(&head_file(&rig.entry, &matched), |h, k| {
        wrappers(h, k, &[12, 21])
    });
    for addr in [&new, &coalesced] {
        edit_head(&head_file(&rig.entry, addr), |h, k| {
            wrappers(h, k, &[21, 31])
        });
    }
    let other = create(
        &StorageClass::Ephemeral.store_root(&rig.state),
        &BindIdentity::new("/another-project", "broca", "unrelated"),
        Cipher::XChaCha20Poly1305,
    )
    .await;
    edit_head(
        &head_file(&StorageClass::Ephemeral.store_root(&rig.state), &other),
        |h, k| {
            wrappers(h, k, &[88]);
        },
    );
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let mut addresses = vec![
        (matched, ChatMatch::ProvisionalMatch),
        (new, ChatMatch::New),
        (coalesced, ChatMatch::New),
        (conflicting.clone(), ChatMatch::New),
    ];
    addresses.sort_by(|(a, _), (b, _)| a.cmp(b));
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Ok(ChatMatchInspection {
            addresses,
            keys: KeyRequirements::from([vec![12, 21], vec![21, 31], vec![31, 12]]),
        })
    );
    let local = install_head(&rig, StorageClass::Durable, &conflicting);
    edit_head(&local, |h, _| h.session_id.0[0] ^= 1);
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
}

#[tokio::test]
async fn incoming_errors_and_headless_folders_keep_the_strict_walk_semantics() {
    let rig = Rig::new();
    let (a, _) = rig.create("duplicate", Cipher::None).await;
    let other = BindIdentity::new("/another-project", "broca", "duplicate");
    let b = create(&rig.entry, &other, Cipher::None).await;
    assert_ne!(a, b);
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    assert!(!rig.state.join("run-index.db").exists());
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    let path = head_file(&rig.entry, &b);
    fs::remove_file(&path).unwrap();
    expect_one(&rig, &lock, &a, ChatMatch::New);
    fs::write(&path, b"torn").unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(CheckError::Refused(codes::FOLDER_UNREADABLE))
    );
    let before = snapshot(&rig.base);
    assert_eq!(
        inspect_chat_matches(
            &lock,
            &rig.entry,
            Some(SESSIONS_FORMAT + 1),
            IndexScope::Preview
        ),
        Err(CheckError::Refused(codes::UPDATE_REQUIRED))
    );
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn incomplete_durable_footprints_and_any_other_class_entries_reserve_the_address() {
    let rig = Rig::new();
    let (addr, _) = rig.create("footprint", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let head_dir = durable(&rig).join("heads").join(&addr.0);
    write(&head_dir, b"not a directory");
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    fs::remove_file(&head_dir).unwrap();
    fs::create_dir(&head_dir).unwrap();
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    let installed = install_head(&rig, StorageClass::Durable, &addr);
    keep_current(&installed);
    fs::remove_file(&installed).unwrap();
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    fs::remove_dir_all(&head_dir).unwrap();

    for folder in ["logs", "objects", "retained"] {
        let path = durable(&rig).join(folder).join(&addr.0);
        write(&path, b"footprint");
        assert_eq!(
            inspect(&rig, &lock, IndexScope::Preview),
            Err(IN_USE),
            "{folder}"
        );
        fs::remove_file(&path).unwrap();
    }
    install_head(&rig, StorageClass::Durable, &addr);
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
    for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
        for folder in ["heads", "logs", "objects", "retained"] {
            let path = class.store_root(&rig.state).join(folder).join(&addr.0);
            write(&path, b"another class");
            assert_eq!(
                inspect(&rig, &lock, IndexScope::Preview),
                Err(IN_USE),
                "{class:?} {folder}"
            );
            fs::remove_file(&path).unwrap();
        }
    }
    install_head(&rig, StorageClass::Ordinary, &addr);
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
}

#[tokio::test]
async fn every_move_fence_blocks_even_a_matching_durable_head() {
    use move_fence::hold::{end_hold, take_hold, Hold, Midstate};

    let rig = Rig::new();
    let (addr, triple) = rig.create("moving", Cipher::None).await;
    let path = install_head(&rig, StorageClass::Durable, &addr);
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
    let left = move_fence::left::left_path(&rig.state, &addr.0);
    write(&left, b"left in another history");
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
    for kind in ["moving", "moved"] {
        let mark = left.with_extension(kind);
        write(&mark, b"present");
        assert_eq!(
            inspect(&rig, &lock, IndexScope::Preview),
            Err(IN_USE),
            "{kind}"
        );
        fs::remove_file(&mark).unwrap();
    }
    let cut_id = "c".repeat(32);
    let cut = rig
        .state
        .join("agent-data/cuts")
        .join(format!("{cut_id}.json"));
    let reference = broca_core::agent_session_ref(&bind(&triple));
    for op in ["activate", "import"] {
        let body = serde_json::json!({
            "step": "none",
            "intent": {"op": op},
            "refs": [{"ref_kind": "broca-session", "ref": reference}],
        });
        write(&cut, body.to_string());
        assert_eq!(
            inspect(&rig, &lock, IndexScope::Preview),
            Err(IN_USE),
            "{op}"
        );
        fs::remove_file(&cut).unwrap();
    }
    let hold = Hold {
        cut_id: cut_id.clone(),
        from_offset: 3,
        midstate: Midstate {
            chaining: "0".repeat(64),
            tail: "616263".into(),
        },
        end_offset: 9,
        digest: "d".repeat(64),
    };
    take_hold(&rig.state, &addr.0, &hold).unwrap().unwrap();
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    fs::write(&path, b"a fence refuses before a damaged head is read").unwrap();
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    end_hold(&rig.state, &addr.0, &cut_id).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(HERE_UNREADABLE)
    );
}

#[tokio::test]
async fn damaged_or_unsupported_current_head_at_the_address_never_uses_kept_versions() {
    let rig = Rig::new();
    let (addr, _) = rig.create("current", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let path = install_head(&rig, StorageClass::Durable, &addr);
    let kept = keep_current(&path);
    let good = fs::read(&kept).unwrap();
    fs::write(&path, b"torn").unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(HERE_UNREADABLE)
    );
    let mut bad_check = good.clone();
    bad_check[8] ^= 1;
    fs::write(&path, bad_check).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(HERE_UNREADABLE)
    );
    for feature in [false, true] {
        fs::write(&path, &good).unwrap();
        edit_head(&path, |h, _| {
            if feature {
                h.features.push("future-feature".into());
            } else {
                h.format += 1;
            }
        });
        assert_eq!(
            inspect(&rig, &lock, IndexScope::Preview),
            Err(CheckError::Refused(codes::UPDATE_REQUIRED))
        );
    }
    fs::write(&path, good).unwrap();
    expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
}

#[tokio::test]
async fn an_encrypted_local_current_head_without_wrappers_is_unreadable() {
    let rig = Rig::new();
    let (addr, _) = rig.create("sealed", Cipher::XChaCha20Poly1305).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let path = install_head(&rig, StorageClass::Durable, &addr);
    keep_current(&path);
    edit_head(&path, |h, _| h.keys.clear());
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(HERE_UNREADABLE)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn links_are_never_followed_to_a_matching_head() {
    use std::os::unix::fs::symlink;

    let rig = Rig::new();
    let (addr, _) = rig.create("linked", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let root = durable(&rig);
    symlink(&rig.entry, &root).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(NO_DESTINATION)
    );
    fs::remove_file(&root).unwrap();
    fs::write(&root, b"not a directory").unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(NO_DESTINATION)
    );
    fs::remove_file(&root).unwrap();

    fs::create_dir(&root).unwrap();
    let heads = root.join("heads");
    symlink(rig.entry.join("heads"), &heads).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(NO_DESTINATION)
    );
    fs::remove_file(&heads).unwrap();
    fs::create_dir(&heads).unwrap();

    let source = head_file(&rig.entry, &addr);
    let local = head_file(&root, &addr);
    let dir = local.parent().unwrap();
    symlink(source.parent().unwrap(), dir).unwrap();
    assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
    fs::remove_file(dir).unwrap();
    fs::create_dir(dir).unwrap();
    symlink(&source, &local).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(NO_DESTINATION)
    );
    fs::remove_file(&local).unwrap();
    fs::create_dir(&local).unwrap();
    assert_eq!(
        inspect(&rig, &lock, IndexScope::Preview),
        Err(NO_DESTINATION)
    );
}

#[tokio::test]
async fn healthy_unrelated_heads_are_read_once() {
    use broca_session_store::backend::head_file_reads;

    let rig = Rig::new();
    let (incoming, _) = rig.create("desired", Cipher::None).await;
    for class in StorageClass::ALL {
        create(
            &class.store_root(&rig.state),
            &BindIdentity::new("/another-project", "broca", class.name()),
            Cipher::None,
        )
        .await;
    }
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let reads = head_file_reads();
    expect_one(&rig, &lock, &incoming, ChatMatch::New);
    assert_eq!(
        head_file_reads() - reads,
        1 + StorageClass::ALL.len() as u64
    );
}

#[tokio::test]
async fn current_and_recovered_names_at_other_addresses_are_checked_despite_the_index() {
    for (with_index, exact) in [(false, false), (true, false), (true, true)] {
        let rig = Rig::new();
        let (addr, triple) = rig.create("desired", Cipher::None).await;
        let lock = state_root_lock::acquire(&rig.state).unwrap();
        if with_index {
            let db = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
            db.rebuild_inventory(&rig.state).unwrap();
            let bind = bind(&triple);
            if exact {
                db.resolve_session_address(&bind, Some(&bind.project_root), None)
                    .unwrap();
            }
            let refs = db
                .resolve_refs(&[&broca_core::agent_session_ref(&bind)])
                .unwrap();
            assert!(refs.complete);
            assert_eq!(refs.sessions.len(), usize::from(exact));
        }
        install_head(&rig, StorageClass::Durable, &addr);
        let misplaced = fs::read(head_file(&rig.entry, &addr)).unwrap();
        for class in StorageClass::ALL {
            let root = class.store_root(&rig.state);
            let different = create(
                &root,
                &BindIdentity::new("/another-project", "broca", "unrelated"),
                Cipher::None,
            )
            .await;
            assert_ne!(different, addr);
            let current = head_file(&root, &different);
            let unrelated = fs::read(keep_current(&current)).unwrap();
            fs::write(&current, &misplaced).unwrap();
            assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
            fs::write(&current, b"torn").unwrap();
            expect_one(&rig, &lock, &addr, ChatMatch::ProvisionalMatch);
            fs::remove_dir_all(current.parent().unwrap().join("v")).unwrap();
            assert_eq!(
                inspect(&rig, &lock, IndexScope::Preview),
                Err(HERE_UNREADABLE)
            );
            fs::remove_dir_all(current.parent().unwrap()).unwrap();

            let competing = create(
                &root,
                &BindIdentity::new("/another-project", &triple.harness, &triple.session),
                Cipher::None,
            )
            .await;
            assert_ne!(competing, addr);
            let current = head_file(&root, &competing);
            keep_current(&current);
            fs::write(&current, &unrelated).unwrap();
            assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
            fs::write(&current, b"torn").unwrap();
            assert_eq!(inspect(&rig, &lock, IndexScope::Preview), Err(IN_USE));
            fs::remove_dir_all(current.parent().unwrap()).unwrap();
        }
    }
}
