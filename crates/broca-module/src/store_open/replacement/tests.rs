use super::*;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, USAGE_FACTS_FEATURE};
use broca_session_store::codec::ByteBuf;
use broca_session_store::head::{ArchiveResidence, MoveResidence, WrappedKey};
use broca_session_store::keys::{self, DataKey};
use broca_session_store::session::Session;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

mod end_to_end;
pub(super) mod moving;
mod original;
mod repairs;
mod sealed;

pub(super) struct Rig {
    pub(super) root: PathBuf,
    pub(super) class: PathBuf,
}

impl Rig {
    pub(super) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "replacement-heads-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let class = root.join(StorageClass::Durable.store_dir());
        fs::create_dir(&class).unwrap();
        fs::write(root.join(MARKER), MARKER_BODY).unwrap();
        Self { root, class }
    }

    pub(super) async fn create(&self, bind: &BindIdentity, key: &DeploymentKey) -> SessionAddr {
        let addr = SessionAddr(broca_core::session_addr(bind));
        Session::create(
            LocalBackend::for_state_root(&self.class, &self.root),
            addr.clone(),
            super::super::triple(bind),
            key,
            false,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        addr
    }

    fn head_path(&self, addr: &SessionAddr) -> PathBuf {
        self.class.join("heads").join(&addr.0).join("head")
    }

    fn change_head(
        &self,
        addr: &SessionAddr,
        key: &DeploymentKey,
        change: impl FnOnce(&mut Head, &DataKey),
    ) {
        let (bytes, version) = LocalBackend::new(&self.class)
            .read_stored_head(addr)
            .unwrap()
            .unwrap();
        let (mut head, data) = head::open(&bytes, key).unwrap();
        change(&mut head, &data);
        let mut bytes = version.to_le_bytes().to_vec();
        bytes.extend(head::seal(&head, &data));
        fs::write(self.head_path(addr), bytes).unwrap();
    }

    async fn expect(
        &self,
        addresses: &[SessionAddr],
        deployment: DeploymentKey,
        expected: PrepareError,
    ) -> Vec<Progress> {
        let before = snapshot(&self.root);
        let (result, events) = self.run(addresses, deployment).await;
        assert_eq!(result, Err(expected));
        assert_eq!(snapshot(&self.root), before);
        events
    }

    async fn run(
        &self,
        addresses: &[SessionAddr],
        deployment: DeploymentKey,
    ) -> (Result<Prepared, PrepareError>, Vec<Progress>) {
        let mut events = Vec::new();
        let result = prepare(&self.root, addresses, Arc::new(deployment), 7, |event| {
            events.push(event);
            Ok::<_, Infallible>(())
        })
        .await;
        (result, events)
    }

    fn assert_only_marker_used(&self, mut before: BTreeMap<PathBuf, Entry>) {
        assert_eq!(
            before.remove(&self.root.join(MARKER)),
            Some(Entry::File(MARKER_BODY.to_vec()))
        );
        assert!(before
            .insert(
                self.root.join(USED_MARKER),
                Entry::File(MARKER_BODY.to_vec())
            )
            .is_none());
        assert_eq!(snapshot(&self.root), before);
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    let mut entries = BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let saved = if kind.is_symlink() {
                Entry::Link(fs::read_link(&path).unwrap())
            } else if kind.is_dir() {
                dirs.push(path.clone());
                Entry::Directory
            } else {
                Entry::File(fs::read(&path).unwrap())
            };
            entries.insert(path, saved);
        }
    }
    entries
}

pub(super) fn plain() -> DeploymentKey {
    DeploymentKey::unloaded(None)
}

pub(super) fn bind(rig: &Rig, session: &str) -> BindIdentity {
    BindIdentity::new(rig.root.join("absent-project"), "broca", session)
}

async fn plain_pair(rig: &Rig) -> [SessionAddr; 2] {
    let mut addresses = [
        rig.create(&bind(rig, "one"), &plain()).await,
        rig.create(&bind(rig, "two"), &plain()).await,
    ];
    addresses.sort();
    addresses
}

#[tokio::test]
async fn empty_inventory_is_ready_once_without_callbacks() {
    for with_heads_dir in [false, true] {
        let rig = Rig::new();
        if with_heads_dir {
            let heads = rig.class.join("heads");
            fs::create_dir_all(heads.join("0000000000000000/v")).unwrap();
            fs::write(heads.join("0000000000000000/v/1"), b"not a current head").unwrap();
            fs::write(heads.join(".DS_Store"), b"metadata").unwrap();
        }
        let before = snapshot(&rig.root);
        let (result, events) = rig.run(&[], plain()).await;
        let prepared = result.unwrap();
        assert!(prepared.chats.is_empty());
        assert!(prepared.required_features.is_empty());
        assert!(prepared.unverified_parts.is_empty());
        assert!(events.is_empty());
        rig.assert_only_marker_used(before);
        assert!(rig
            .expect(&[], plain(), PrepareError::BadInput)
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn local_and_moving_chats_settle_without_using_damaged_kept_heads() {
    let rig = Rig::new();
    let local = rig.create(&bind(&rig, "local"), &plain()).await;
    let mut addresses = vec![local.clone()];
    let mut moving = None;
    for residence in [
        Residence::Moving("cut".into()),
        Residence::Moved(MoveResidence {
            holder: "other-computer".into(),
            cut_id: "cut".into(),
            holder_box: None,
        }),
        Residence::Archived(ArchiveResidence {
            archive: "archive".into(),
            cut_id: "cut".into(),
        }),
    ] {
        let addr = rig
            .create(
                &bind(&rig, &format!("fenced-{}", addresses.len())),
                &plain(),
            )
            .await;
        if matches!(residence, Residence::Moving(_)) {
            moving = Some(addr.clone());
        }
        rig.change_head(&addr, &plain(), |head, _| head.residence = residence);
        addresses.push(addr);
    }
    let moving = moving.unwrap();
    let is_settled = |addr: &SessionAddr| addr == &local || addr == &moving;
    for addr in &addresses {
        let versions = rig.head_path(addr).with_file_name("v");
        for kept in fs::read_dir(versions).unwrap() {
            fs::write(kept.unwrap().path(), b"not a head").unwrap();
        }
    }
    assert!(!bind(&rig, "local").project_root.exists());
    fs::write(
        rig.root.join(FEATURE_FLOOR_FILENAME),
        format!("{USAGE_FACTS_FEATURE}\n"),
    )
    .unwrap();
    addresses.sort();
    let fenced_files = || {
        snapshot(&rig.root)
            .into_iter()
            .filter(|(path, _)| {
                addresses
                    .iter()
                    .filter(|addr| !is_settled(addr))
                    .any(|addr| {
                        path.components()
                            .any(|part| part.as_os_str() == addr.0.as_str())
                    })
            })
            .collect::<BTreeMap<_, _>>()
    };
    let before = fenced_files();
    let (result, events) = rig.run(&addresses, plain()).await;
    let prepared = result.unwrap();
    assert_eq!(prepared.chats.len(), addresses.len());
    let backend = LocalBackend::new(&rig.class);
    for addr in &addresses {
        let (bytes, _) = backend.read_stored_head(addr).unwrap().unwrap();
        let (head, _) = head::open(&bytes, &plain()).unwrap();
        let chat = &prepared.chats[addr];
        assert_eq!(chat.session_id, head.session_id);
        assert_eq!(chat.triple, head.triple);
        assert_eq!(chat.residence, head.residence);
        assert_eq!(chat.features, head.features);
        assert_eq!(chat.earlier, head.earlier());
        if is_settled(addr) {
            assert_eq!(head.residence, Residence::Local(()));
            assert_eq!(chat.outcome, Outcome::Kept { repair: None });
            assert!(chat
                .features
                .iter()
                .any(|name| name == RESTORE_BOUNDARY_FEATURE));
        } else {
            assert_eq!(chat.outcome, Outcome::Fenced);
        }
    }
    assert!(prepared
        .required_features
        .contains(RESTORE_BOUNDARY_FEATURE));
    assert!(!prepared.required_features.contains(USAGE_FACTS_FEATURE));
    assert_eq!(
        prepared.required_features,
        prepared
            .chats
            .values()
            .flat_map(|chat| chat.features.iter().cloned())
            .collect(),
    );
    assert_eq!(fenced_files(), before);
    let mut expected = sealed::checked_events(&addresses);
    expected.extend(
        addresses
            .iter()
            .filter(|addr| is_settled(addr))
            .cloned()
            .map(|addr| Progress::Completed { addr }),
    );
    assert_eq!(events, expected);
}

#[tokio::test]
async fn refused_markers_do_not_start_head_checks() {
    for (marker, used) in [
        (None, false),
        (Some(&b"broca-replacement/v2\n"[..]), false),
        (Some(&b"broca-replacement/v1"[..]), false),
        (None, true),
        (Some(MARKER_BODY), true),
    ] {
        let rig = Rig::new();
        let addresses = plain_pair(&rig).await;
        if let Some(marker) = marker {
            fs::write(rig.root.join(MARKER), marker).unwrap();
        } else {
            fs::remove_file(rig.root.join(MARKER)).unwrap();
        }
        if used {
            fs::create_dir(rig.root.join(USED_MARKER)).unwrap();
        }
        assert!(rig
            .expect(&addresses, plain(), PrepareError::BadInput)
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn wrong_duplicate_unsorted_and_same_size_substituted_addresses_are_refused() {
    for case in 0..4 {
        let rig = Rig::new();
        let [first, last] = plain_pair(&rig).await;
        let addresses = match case {
            0 => [first, SessionAddr("../../other".into())],
            1 => [first.clone(), first],
            2 => [last, first],
            _ => [SessionAddr("0000000000000000".into()), last],
        };
        assert!(rig
            .expect(&addresses, plain(), PrepareError::BadInput)
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn missing_class_and_unexpected_inventory_entries_are_refused() {
    for entry in [
        None,
        Some(".DS_Store"),
        Some("not-an-address"),
        Some("0000000000000000/head"),
    ] {
        let rig = Rig::new();
        if let Some(entry) = entry {
            fs::create_dir_all(rig.class.join("heads").join(entry)).unwrap();
        } else {
            fs::remove_dir(&rig.class).unwrap();
        }
        assert!(rig
            .expect(&[], plain(), PrepareError::BadInput)
            .await
            .is_empty());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn links_at_every_inventory_boundary_are_refused() {
    use std::os::unix::fs::symlink;

    for location in 0..6 {
        let rig = Rig::new();
        let addresses = plain_pair(&rig).await;
        let head = rig.head_path(&addresses[1]);
        let link = match location {
            0 => rig.root.join(MARKER),
            1 => rig.root.join(USED_MARKER),
            2 => rig.class.clone(),
            3 => rig.class.join("heads"),
            4 => head.parent().unwrap().to_path_buf(),
            _ => head,
        };
        let target = rig.root.join("target");
        if location != 1 {
            fs::rename(&link, &target).unwrap();
        }
        symlink(target, &link).unwrap();
        assert!(rig
            .expect(&addresses, plain(), PrepareError::BadInput)
            .await
            .is_empty());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn marker_lookup_io_is_not_treated_as_absence() {
    let rig = Rig::new();
    let before = snapshot(&rig.root);
    assert_eq!(
        prepare(
            &rig.root.join(MARKER),
            &[],
            Arc::new(plain()),
            7,
            |_| -> Result<(), Infallible> {
                panic!("a failed marker lookup must not emit progress");
            }
        )
        .await,
        Err(PrepareError::Io(io::ErrorKind::NotADirectory)),
    );
    assert_eq!(snapshot(&rig.root), before);
}

#[tokio::test]
async fn last_head_refusals_leave_the_whole_tree_unchanged() {
    for (name, expected) in [
        ("authentication", PrepareError::UnrestorableChat),
        ("wrong bind", PrepareError::UnrestorableChat),
        ("creating", PrepareError::UnrestorableChat),
        ("recovering", PrepareError::UnrestorableChat),
        ("unknown feature", PrepareError::UnsupportedFormat),
    ] {
        let rig = Rig::new();
        let addresses = plain_pair(&rig).await;
        fs::write(
            rig.root.join(FEATURE_FLOOR_FILENAME),
            b"floor must not change",
        )
        .unwrap();
        let last = &addresses[1];
        if name == "authentication" {
            let path = rig.head_path(last);
            let mut bytes = fs::read(&path).unwrap();
            bytes[size_of::<Version>()] ^= 1;
            fs::write(path, bytes).unwrap();
        } else {
            rig.change_head(last, &plain(), |head, _| match name {
                "wrong bind" => head.triple.session.push_str("-other"),
                "creating" => head.residence = Residence::Creating(head.generation),
                "recovering" => head.residence = Residence::Recovering(head.generation),
                "unknown feature" => head.features.push("future-feature".into()),
                _ => panic!("unknown fixture case"),
            });
        }
        assert_eq!(
            rig.expect(&addresses, plain(), expected).await,
            [Progress::HeadChecked {
                addr: addresses[0].clone()
            }],
            "{name}"
        );
    }
}

#[tokio::test]
async fn authenticated_reference_keys_must_be_unique_across_project_roots() {
    let rig = Rig::new();
    let first = bind(&rig, "same-name");
    let second = BindIdentity::new(
        rig.root.join("another-project"),
        &first.harness,
        &first.session,
    );
    let mut addresses = [
        rig.create(&first, &plain()).await,
        rig.create(&second, &plain()).await,
    ];
    addresses.sort();
    assert_eq!(
        rig.expect(&addresses, plain(), PrepareError::BadInput)
            .await,
        [Progress::HeadChecked {
            addr: addresses[0].clone()
        }],
    );
}

#[tokio::test]
async fn even_an_address_matching_an_unkeyable_bind_is_refused() {
    let rig = Rig::new();
    let mut bind = bind(&rig, "old-session");
    let addr = rig.create(&bind, &plain()).await;
    bind.session.push_str("\u{1f}invalid");
    rig.change_head(&addr, &plain(), |head, _| {
        head.triple.session = bind.session.clone()
    });
    let forged = SessionAddr(broca_core::session_addr(&bind));
    fs::rename(
        rig.head_path(&addr).parent().unwrap(),
        rig.head_path(&forged).parent().unwrap(),
    )
    .unwrap();
    assert!(rig
        .expect(&[forged], plain(), PrepareError::UnrestorableChat)
        .await
        .is_empty());
}

async fn head_with_format(format: u32, expected: PrepareError) {
    let rig = Rig::new();
    let addr = rig.create(&bind(&rig, "old-session"), &plain()).await;
    rig.change_head(&addr, &plain(), |head, _| head.format = format);
    assert!(rig.expect(&[addr], plain(), expected).await.is_empty());
}

#[tokio::test]
async fn a_newer_head_format_requires_an_update() {
    head_with_format(head::HEAD_FORMAT + 1, PrepareError::UnsupportedFormat).await;
}

#[tokio::test]
async fn a_head_format_of_zero_is_damage_not_an_update() {
    head_with_format(0, PrepareError::UnrestorableChat).await;
}

#[tokio::test]
async fn missing_a_loaded_key_is_distinct_from_a_wrong_value() {
    for (deployment, expected) in [
        (plain(), PrepareError::MissingKey),
        (DeploymentKey::new(13, &[9; 32]), PrepareError::MissingKey),
        (
            DeploymentKey::new(12, &[9; 32]),
            PrepareError::UnrestorableChat,
        ),
    ] {
        let rig = Rig::new();
        let correct = DeploymentKey::new(12, &[8; 32]);
        let addr = rig.create(&bind(&rig, "encrypted"), &correct).await;
        deployment.set_granted(BTreeSet::from([12, 13]));
        assert!(rig.expect(&[addr], deployment, expected).await.is_empty());
    }
}

#[tokio::test]
async fn only_the_chosen_loaded_wrapper_is_opened() {
    for wrong_preferred in [false, true] {
        let rig = Rig::new();
        let primary = DeploymentKey::new(12, &[8; 32]);
        let other = DeploymentKey::new(13, &[9; 32]);
        let addr = rig.create(&bind(&rig, "encrypted"), &primary).await;
        rig.change_head(&addr, &primary, |head, data| {
            head.keys.push(WrappedKey {
                id: data.id,
                deployment: 13,
                wrapped: ByteBuf(keys::wrap(&other, &head.session_id, data).unwrap()),
            });
        });
        let deployment = if wrong_preferred {
            DeploymentKey::new(12, &[0; 32])
        } else {
            DeploymentKey::unloaded(12)
        };
        deployment.set_granted(BTreeSet::from([12, 13]));
        assert!(deployment.install(other));
        if wrong_preferred {
            assert!(rig
                .expect(&[addr], deployment, PrepareError::UnrestorableChat)
                .await
                .is_empty());
        } else {
            rig.change_head(&addr, &primary, |head, _| {
                head.residence = Residence::Moving("cut".into());
            });
            let (result, events) = rig.run(std::slice::from_ref(&addr), deployment).await;
            let prepared = result.unwrap();
            assert_eq!(prepared.chats[&addr].residence, Residence::Local(()));
            assert_eq!(
                prepared.chats[&addr].outcome,
                Outcome::Kept { repair: None }
            );
            assert_eq!(
                events,
                [
                    Progress::HeadChecked { addr: addr.clone() },
                    Progress::Completed { addr }
                ]
            );
        }
    }
}

#[tokio::test]
async fn callback_failure_stops_before_the_next_head_and_leaks_no_detail() {
    let rig = Rig::new();
    let addresses = plain_pair(&rig).await;
    let before = snapshot(&rig.root);
    let mut events = Vec::new();
    let error = prepare(&rig.root, &addresses, Arc::new(plain()), 7, |event| {
        events.push(event);
        Err(io::Error::other("/secret-path/sentinel"))
    })
    .await
    .unwrap_err();
    assert_eq!(error, PrepareError::InterruptedProgress);
    assert!(!format!("{error} {error:?}").contains("sentinel"));
    assert_eq!(
        events,
        [Progress::HeadChecked {
            addr: addresses[0].clone()
        }]
    );
    assert_eq!(snapshot(&rig.root), before);
}

#[tokio::test]
async fn completed_callback_after_the_proof_can_stop_before_the_next_writer() {
    use broca_session_store::record::Record;

    let rig = Rig::new();
    let addresses = plain_pair(&rig).await;
    let before = fs::read(rig.head_path(&addresses[1])).unwrap();
    let mut events = Vec::new();
    let result = prepare(&rig.root, &addresses, Arc::new(plain()), 7, |event| {
        let completed = matches!(event, Progress::Completed { .. });
        events.push(event);
        if completed {
            Err(())
        } else {
            Ok(())
        }
    })
    .await;
    assert_eq!(result, Err(PrepareError::InterruptedProgress));
    assert_eq!(
        events,
        [
            Progress::HeadChecked {
                addr: addresses[0].clone()
            },
            Progress::HeadChecked {
                addr: addresses[1].clone()
            },
            Progress::Completed {
                addr: addresses[0].clone()
            },
        ]
    );
    let backend = LocalBackend::new(&rig.class);
    let (bytes, _) = backend.read_stored_head(&addresses[0]).unwrap().unwrap();
    let (head, _) = head::open(&bytes, &plain()).unwrap();
    let view = Session::view(&backend, addresses[0].clone(), &head.triple, &plain())
        .await
        .unwrap();
    assert!(
        matches!(&view.ledger_tail_until(|_| true).await.unwrap()[0].1, Record::RestoreBoundary(boundary) if boundary.at_ms == 7)
    );
    assert_eq!(fs::read(rig.head_path(&addresses[1])).unwrap(), before);
    assert!(rig.root.join(USED_MARKER).is_file());
}
