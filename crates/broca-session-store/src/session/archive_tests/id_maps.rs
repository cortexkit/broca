//! The id maps an archive's imports store. Each names every id so far, so one is enough: a seal
//! lets go of the others.

use futures::executor::block_on;

use super::imports::{ids, import, receipt, Import, ROWS};
use super::{addr, deployment, load, triple, try_create, Folder, START};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::keys::Cipher;
use crate::session::import::id_map_name;
use crate::session::{restore, Session, GRACE_MS};

cipher_tests!(
    only_the_last_of_many_id_maps_is_left_after_the_seal,
    a_seal_or_a_collection_that_stops_keeps_what_the_next_import_needs,
    a_restore_needs_an_archives_last_id_map_and_no_replaced_one,
);

async fn write<B: SessionBackend>(session: &mut Session<B>, imports: &[Import]) {
    let import = imports.last().unwrap();
    let map = ids(&imports.iter().collect::<Vec<_>>());
    session
        .append_import(&import.records, import.media.clone(), map, &receipt())
        .await
        .unwrap();
}

fn step(imports: &[Import]) -> Import {
    let at = imports.len() as u64;
    import(&format!("step{at}"), 901 + at * ROWS)
}

/// The stored id maps, and the bytes they take together.
async fn maps(backend: &MemoryBackend) -> (Vec<String>, u64) {
    let mut names = backend.object_names(&addr());
    names.retain(|name| name.ends_with("-imported-ids"));
    let mut bytes = 0;
    for name in &names {
        bytes += backend.object_size(&addr(), name).await.unwrap().unwrap();
    }
    (names, bytes)
}

/// Every id of every import finds its row.
async fn resolves<B: SessionBackend>(session: &Session<B>, imports: &[Import]) {
    for (mid, ordinal) in imports.iter().flat_map(|import| &import.ids) {
        assert_eq!(session.find_message(mid).await.unwrap(), Some(*ordinal));
        let entry = session.entry_by_mid(mid).await.unwrap().unwrap();
        assert_eq!(entry.ordinal, *ordinal);
    }
}

/// Sixteen steps, sealed once at the end or after every fourth. The maps take more than eight
/// times the last one's size until the log they were written to is deleted, and then only its
/// own.
fn only_the_last_of_many_id_maps_is_left_after_the_seal(cipher: Cipher) {
    block_on(async {
        for sealed_every in [16, 4] {
            let backend = MemoryBackend::default();
            let mut session = try_create(&backend, cipher, START).await.unwrap();
            let mut imports = Vec::new();
            for at in 1..=16 {
                imports.push(step(&imports));
                write(&mut session, &imports).await;
                if at % sealed_every == 0 {
                    session.seal_import_end(at).await.unwrap();
                }
            }
            let (all, before) = maps(&backend).await;
            assert_eq!(all.len(), 16);
            resolves(&session, &imports).await;

            session.collect(GRACE_MS + 16).await.unwrap();
            let last = id_map_name(session.operations.imported_ids.as_ref().unwrap());
            let (left, after) = maps(&backend).await;
            assert_eq!(left, [last]);
            assert!(before > 8 * after, "{before} bytes before, {after} after");
            resolves(&session, &imports).await;
            session.close().await.unwrap();

            let mut session = load(&backend, cipher).await.unwrap();
            resolves(&session, &imports).await;
            imports.push(step(&imports));
            write(&mut session, &imports).await;
            session.seal_import_end(17).await.unwrap();
            resolves(&session, &imports).await;
        }
    });
}

/// Whichever write of a seal, or of the collection after it, is the last that lands, the archive
/// opens, resolves every id and takes the next import.
fn a_seal_or_a_collection_that_stops_keeps_what_the_next_import_needs(cipher: Cipher) {
    block_on(async {
        let (mut unsealed, mut uncollected) = (0, 0);
        for writes in 0.. {
            let backend = MemoryBackend::default();
            let mut session = try_create(&backend, cipher, START).await.unwrap();
            let mut imports = Vec::new();
            for _ in 0..3 {
                imports.push(step(&imports));
                write(&mut session, &imports).await;
            }
            backend.crash_after(Some(writes));
            let sealed = session.seal_import_end(1).await.is_ok();
            let done = sealed && session.collect(GRACE_MS + 1).await.is_ok();
            backend.crash_after(None);
            drop(session);

            let mut session = load(&backend, cipher).await.unwrap();
            resolves(&session, &imports).await;
            if session.conversation.window_start() == START.first_ordinal {
                unsealed += 1;
                assert_eq!(maps(&backend).await.0.len(), 3);
            } else if !done {
                uncollected += 1;
            }
            imports.push(step(&imports));
            write(&mut session, &imports).await;
            session.seal_import_end(2).await.unwrap();
            session.collect(2 * GRACE_MS).await.unwrap();
            assert_eq!(maps(&backend).await.0.len(), 1);
            resolves(&session, &imports).await;
            if done {
                break;
            }
        }
        assert!(unsealed > 3 && uncollected > 3, "{unsealed} {uncollected}");
    });
}

/// A restore keeps an archive whose replaced id maps are deleted, and one that still holds
/// them. It names the current one when it is missing.
fn a_restore_needs_an_archives_last_id_map_and_no_replaced_one(cipher: Cipher) {
    block_on(async {
        let folder = Folder::new();
        let store = || LocalBackend::new(&folder.0);
        let deployment = deployment(cipher);
        let mut session = try_create(store(), cipher, START).await.unwrap();
        let mut imports = Vec::new();
        for _ in 0..3 {
            imports.push(step(&imports));
            write(&mut session, &imports).await;
        }
        let complete = || async {
            let found = restore::check(&store(), &addr(), &deployment).await;
            assert_eq!(found.unwrap(), None);
        };
        complete().await;
        session.seal_import_end(1).await.unwrap();
        complete().await;
        session.collect(GRACE_MS + 1).await.unwrap();
        complete().await;

        let last = id_map_name(session.operations.imported_ids.as_ref().unwrap());
        let version = session.head_version();
        session.close().await.unwrap();
        let view = Session::view(store(), addr(), &triple(), &deployment).await;
        resolves(&view.unwrap(), &imports).await;
        let store = store();
        store.delete_object(&addr(), &last, version).await.unwrap();
        let found = restore::check(&store, &addr(), &deployment).await.unwrap();
        assert!(
            matches!(&found, Some(restore::Finding::Lacks(what)) if what.contains(&last)),
            "{found:?}"
        );
    });
}
