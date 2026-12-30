//! A rollback-journal cut after SQLite updates page one to grow a database, but before it writes
//! the new pages. Construct the two files directly so the test does not race a subprocess kill.

pub fn growing_commit_cut(committed: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let page_size = usize::from(u16::from_be_bytes(committed[16..18].try_into().unwrap()));
    assert!(page_size >= 512);
    let pages = u32::try_from(committed.len() / page_size).unwrap();
    assert_eq!(committed.len(), pages as usize * page_size);
    assert_eq!(
        u32::from_be_bytes(committed[28..32].try_into().unwrap()),
        pages
    );
    assert_eq!(committed[18..20], [1, 1], "rollback-journal mode");
    assert_eq!(committed[24..28], committed[92..96]);

    let mut after = committed.to_vec();
    after[28..32].copy_from_slice(&(pages + 3).to_be_bytes());

    // The hot journal names the old size and holds the original page one. The checksum is the
    // nonce plus the bytes at each 200-byte step backwards through that page.
    let mut journal = vec![0; 512];
    journal[..8].copy_from_slice(&[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]);
    journal[8..12].copy_from_slice(&1_u32.to_be_bytes());
    let nonce = 0x1234_5678_u32;
    journal[12..16].copy_from_slice(&nonce.to_be_bytes());
    journal[16..20].copy_from_slice(&pages.to_be_bytes());
    journal[20..24].copy_from_slice(&512_u32.to_be_bytes());
    journal[24..28].copy_from_slice(&(page_size as u32).to_be_bytes());
    journal.extend_from_slice(&1_u32.to_be_bytes());
    journal.extend_from_slice(&committed[..page_size]);
    let checksum = (1..page_size)
        .rev()
        .skip(199)
        .step_by(200)
        .fold(nonce, |sum, at| sum.wrapping_add(u32::from(committed[at])));
    journal.extend_from_slice(&checksum.to_be_bytes());
    (after, journal)
}
