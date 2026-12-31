use super::*;

#[tokio::test]
async fn whole_partial_and_empty_first_journal_temps_leave_start_ordinary() {
    let rig = Rig::placing().await;
    let whole = fs::read(rig.journal()).unwrap();
    let tempfile = rig.private().join(JOURNAL_TEMP);
    fs::rename(rig.journal(), &tempfile).unwrap();
    let saved = fs::read(rig.saved()).unwrap();
    let run = Run::default();
    for contents in [&whole[..], &whole[..whole.len() / 2], &[]] {
        fs::write(&tempfile, contents).unwrap();
        assert_eq!(
            rig.start(&run).await,
            Ok(()),
            "temp length {}",
            contents.len()
        );
        assert_eq!(run.counts(), (0, 0, 0));
        assert_eq!(fs::read(&tempfile).unwrap(), contents);
        assert_eq!(fs::read(rig.saved()).unwrap(), saved);
        assert_eq!(fs::read_dir(rig.private()).unwrap().count(), 1);
        assert!(!rig.marker().exists());
        assert!(!rig.refused().exists());
        assert!(!rig.progress().exists());
        assert!(!rig.sentinel().exists());
    }
}

#[tokio::test]
async fn first_journal_temp_does_not_hide_other_evidence() {
    let rig = Rig::placing().await;
    let tempfile = rig.private().join(JOURNAL_TEMP);
    fs::rename(rig.journal(), &tempfile).unwrap();
    let whole = fs::read(&tempfile).unwrap();
    let run = Run::default();

    let sentinel = format!("broca-restore-pending/v1:{}", rig::RUN);
    for (entry, bytes) in [
        (rig.private().join("foreign"), &b"foreign"[..]),
        (rig.journal(), &b"torn"[..]),
        (rig.marker(), &b"foreign marker"[..]),
        (rig.progress(), &b"saved progress"[..]),
        (rig.refused(), &b"saved refusal"[..]),
        (rig.sentinel(), sentinel.as_bytes()),
    ] {
        fs::write(&entry, bytes).unwrap();
        assert_eq!(
            rig.start(&run).await,
            Err(DAMAGED),
            "{:?}",
            entry.file_name()
        );
        assert_eq!(run.counts(), (0, 0, 0));
        assert_eq!(fs::read(&entry).unwrap(), bytes);
        assert_eq!(fs::read(&tempfile).unwrap(), whole);
        assert_eq!(rig.refused().exists(), entry == rig.refused());
        fs::remove_file(entry).unwrap();
    }
}

#[tokio::test]
async fn first_journal_temp_must_be_a_real_regular_file() {
    let rig = Rig::placing().await;
    let tempfile = rig.private().join(JOURNAL_TEMP);
    fs::remove_file(rig.journal()).unwrap();
    fs::create_dir(&tempfile).unwrap();
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert!(tempfile.is_dir());
    #[cfg(unix)]
    {
        fs::remove_dir(&tempfile).unwrap();
        std::os::unix::fs::symlink(rig.saved(), &tempfile).unwrap();
        assert_eq!(rig.start(&run).await, Err(DAMAGED));
        assert_eq!(fs::read_link(&tempfile).unwrap(), rig.saved());
    }
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(!rig.refused().exists());
}
