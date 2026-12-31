use super::head;
use crate::codec::{ByteBuf, Id128};
use crate::head::{
    preview_restore, preview_restore_keys, preview_stopped, seal, HeadError, Residence, WrappedKey,
    PLAIN_PAD,
};
use crate::keys::{wrap, Cipher, DeploymentKey};
use broca_records::floor::REPLACED_HISTORY_FEATURE;

#[test]
fn a_plain_local_head_has_no_key_requirements() {
    let (head, key) = head(&DeploymentKey::unloaded(1), Cipher::None);
    let bytes = seal(&head, &key);
    let preview = preview_stopped(&bytes).unwrap();
    assert_eq!(preview.triple, head.triple);
    assert_eq!(preview.session_id, head.session_id);
    assert_eq!(preview.incarnation, head.incarnation);
    assert_eq!(preview.cipher, Cipher::None);
    assert!(preview.is_local);
    assert!(preview.deployment_ids.is_empty());

    assert_eq!(preview_restore(&bytes).unwrap(), head.triple);
    let triple = preview_restore_keys(&bytes, |_| panic!("a plain head reports no alternatives"));
    assert_eq!(triple.unwrap(), head.triple);
}

#[test]
fn a_damaged_plain_head_refuses() {
    let (head, key) = head(&DeploymentKey::unloaded(1), Cipher::None);
    let mut bytes = seal(&head, &key);
    bytes[PLAIN_PAD] ^= 1;

    assert!(matches!(
        preview_stopped(&bytes),
        Err(HeadError::Authentication)
    ));
    assert!(matches!(
        preview_restore(&bytes),
        Err(HeadError::Authentication)
    ));
}

#[test]
fn an_encrypted_nonlocal_head_reports_deployment_alternatives_in_wrapper_order() {
    let deployment = DeploymentKey::new(9, &[1; 32]);
    let (mut head, key) = head(&deployment, Cipher::XChaCha20Poly1305);
    head.residence = Residence::Moving("cut".into());
    let alternative = DeploymentKey::new(3, &[2; 32]);
    head.keys.push(WrappedKey {
        id: key.id,
        deployment: alternative.id(),
        wrapped: ByteBuf(wrap(&alternative, &head.session_id, &key).unwrap()),
    });
    let bytes = seal(&head, &key);
    let preview = preview_stopped(&bytes).unwrap();
    assert_eq!(preview.triple, head.triple);
    assert_eq!(preview.session_id, head.session_id);
    assert_eq!(preview.incarnation, head.incarnation);
    assert_eq!(preview.cipher, Cipher::XChaCha20Poly1305);
    assert!(!preview.is_local);
    assert_eq!(preview.deployment_ids, [9, 3]);

    let mut alternatives = None;
    let triple = preview_restore_keys(&bytes, |ids| alternatives = Some(ids)).unwrap();
    assert_eq!(triple, head.triple);
    assert_eq!(alternatives, Some(vec![9, 3]));
}

#[test]
fn an_encrypted_head_without_wrappers_refuses() {
    let (mut head, key) = head(&DeploymentKey::new(9, &[1; 32]), Cipher::XChaCha20Poly1305);
    head.keys.clear();
    let bytes = seal(&head, &key);

    assert!(matches!(
        preview_stopped(&bytes),
        Err(HeadError::Authentication)
    ));
    let preview =
        preview_restore_keys(&bytes, |_| panic!("a refused head reports no alternatives"));
    assert!(matches!(preview, Err(HeadError::Authentication)));
}

#[test]
fn changing_the_served_identity_does_not_change_the_previewed_physical_incarnation() {
    let (mut head, key) = head(&DeploymentKey::unloaded(1), Cipher::None);
    let physical = Id128([1; 16]);
    head.incarnation = physical;
    head.features.push(REPLACED_HISTORY_FEATURE.into());

    for served in [Id128([2; 16]), Id128([3; 16])] {
        head.history_identity = Some(served);
        assert_eq!(head.served_incarnation(), served);
        let preview = preview_stopped(&seal(&head, &key)).unwrap();
        assert_eq!(preview.incarnation, physical);
    }
}
