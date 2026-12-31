use broca_session_store::keys::Cipher;
use cortexkit_role_llm_runner::errors;

use super::*;

/// A runner that serves the first page of each file, then loses access to some files.
struct Source {
    packed: Arc<Packed>,
    /// The code of the refusal; `None` is an outage.
    refusal: Option<&'static str>,
}

#[async_trait]
impl PackageSource for Source {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError> {
        match (read.media_ref, read.offset, self.refusal) {
            (Some("file"), 1.., None) => Err(PageError::Unavailable("source offline".into())),
            (Some("file" | "attachment" | "result-part"), 1.., Some(code)) => {
                Err(PageError::Refused {
                    code: code.into(),
                    message: "no such page".into(),
                })
            }
            _ => self.packed.page(read).await,
        }
    }
}

#[tokio::test]
async fn explicitly_gone_media_survive_import_without_bytes_even_after_a_page() {
    let names = ["file", "attachment", "result-part", "kept"];
    let bytes = names.map(|name| name.as_bytes().repeat(PAGE));
    let digests = bytes.each_ref().map(|bytes| hex(bytes));
    let file = |index: usize| {
        let mut file = json!({
            "kind": "file", "media_ref": names[index], "mime": "text/plain",
            "sha256": digests[index], "bytes": bytes[index].len(),
        });
        if index != 2 {
            file["id"] = json!(names[index]);
        }
        file
    };
    let entries = [
        Entry::new(
            1,
            "user-1".into(),
            package::Role::User,
            serde_json::from_value(json!([file(0), file(3)])).unwrap(),
        ),
        Entry::new(
            2,
            "reply-1".into(),
            package::Role::Assistant,
            serde_json::from_value(json!([
                {"kind": "tool", "id": "call-one", "call_id": "one", "name": "read", "input": {},
                 "status": "completed", "output": "see file", "output_format": "text",
                 "attachments": [file(1)]},
                {"kind": "tool", "id": "call-two", "call_id": "two", "name": "read", "input": {},
                 "status": "completed", "output_parts": [
                      {"kind": "text", "text": "file after text"}, file(2)]},
            ]))
            .unwrap(),
        ),
    ];
    let media = digests.iter().cloned().zip(bytes.clone()).collect();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let packed = Arc::new(Packed::of(&entries, &media, header(false)));
        let mut actor = empty_with_deployment(None, deployment().creating(cipher)).await;
        let mut request = command(&packed, packed.request(), Told::default());
        request.packages = Arc::new(Source {
            packed: packed.clone(),
            refusal: None,
        });
        let outage = refusal(asked(&mut actor, request.clone()).await);
        assert_eq!(outage.code, errors::HARNESS_MOVE_SOURCE_UNAVAILABLE);
        assert!(actor.empty(), "an outage must not publish the import");

        // Only the source's own word that the bytes are gone may cost the chat a file.
        for (code, expected) in [
            (
                errors::HARNESS_MOVE_PACKAGE_GONE,
                errors::HARNESS_MOVE_PACKAGE_GONE,
            ),
            ("unknown_media", errors::HARNESS_MOVE_PACKAGE_INVALID),
        ] {
            request.packages = Arc::new(Source {
                packed: packed.clone(),
                refusal: Some(code),
            });
            let refused = refusal(asked(&mut actor, request.clone()).await);
            assert_eq!(refused.code, expected);
            assert!(actor.empty(), "{code} must not publish the import");
        }

        request.packages = Arc::new(Source {
            packed: packed.clone(),
            refusal: Some(errors::HARNESS_MOVE_MEDIA_GONE),
        });
        let outcome = asked(&mut actor, request).await;
        assert!(matches!(outcome, StoreOutcome::MovedIn(_)), "{outcome:?}");
        assert_eq!(actor.session.head().cipher(), cipher);
        for (index, digest) in digests.iter().enumerate() {
            let named = actor.session.named_media(digest).await.unwrap().unwrap();
            assert_eq!(named.reference.byte_size, bytes[index].len() as u64);
            assert_eq!(named.stored(), index == 3, "{}", names[index]);
            assert!(packed
                .reads
                .lock()
                .unwrap()
                .contains(&(Some(names[index].into()), 0)));
            if named.stored() {
                assert_eq!(
                    actor.session.named_media_bytes(&named).await.unwrap(),
                    bytes[index]
                );
            }
        }
    }
}
