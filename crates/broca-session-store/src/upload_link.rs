//! Private upload links in send acceptance records.

use broca_protocol::json::Json;
use serde_json::Value;

use crate::backend::SessionBackend;
use crate::idindex::IdKind;
use crate::record::Record;
use crate::session::{Session, SessionError};

#[cfg(test)]
pub(crate) mod tests_support {
    thread_local! {
        pub(crate) static CHECKED_RECORDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}

/// The metadata originally returned by commit. The MIME need not be the type detected in the
/// stored bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadLink {
    pub sha256: String,
    pub bytes: u64,
    pub mime: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadLinkLookup {
    Absent,
    /// At least one entry with the tag was malformed, or the entries disagreed.
    Refused,
    Found(UploadLink),
}

/// Use the same acceptance rule when filing a tag and checking the record named by the index.
pub(crate) fn with_entries<T: Default>(record: &Record, read: impl FnOnce(&[Value]) -> T) -> T {
    #[cfg(test)]
    tests_support::CHECKED_RECORDS.with(|n| n.set(n.get() + 1));
    let receipt = match record {
        Record::RunStart(start) if start.seeded != Some(true) && start.submission_id.is_none() => {
            return start
                .run_choices
                .as_ref()
                .and_then(|choices| choices.get("record"))
                .and_then(entries)
                .map_or_else(T::default, read);
        }
        Record::QueuedSend(send) => send.receipt.as_ref(),
        Record::Steer(steer) => steer.receipt.as_ref(),
        _ => None,
    };
    // The usual receipt doesn't carry links. Don't parse its canonical JSON just to find that out.
    receipt
        .filter(|json| json.text().contains("\"uploads\":"))
        .map_or_else(T::default, |receipt: &Json| {
            entries(&receipt.parse()).map_or_else(T::default, read)
        })
}

fn entries(body: &Value) -> Option<&[Value]> {
    Some(body.get("uploads")?.as_array()?.as_slice())
}

pub(crate) fn entry_tag(entry: &Value) -> Option<&str> {
    entry.get("tag")?.as_str().filter(|tag| lower_hex(tag))
}

fn lower_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl UploadLink {
    fn from_entry(entry: &Value, upload_max: u64) -> Option<Self> {
        let fields = entry.as_object()?;
        if fields.len() != 4 {
            return None;
        }
        let sha256 = fields.get("sha256")?.as_str().filter(|s| lower_hex(s))?;
        let bytes = fields
            .get("bytes")?
            .as_u64()
            .filter(|n| (1..=upload_max).contains(n))?;
        let mime = fields.get("mime")?.as_str().filter(|s| !s.is_empty())?;
        Some(Self {
            sha256: sha256.into(),
            bytes,
            mime: mime.into(),
        })
    }
}

impl<B: SessionBackend> Session<B> {
    /// Reads only the acceptance records named by the tag's ledger index. The upload bound comes
    /// from the caller. A found link does not establish that its object still exists.
    pub async fn upload_link(
        &self,
        tag: &str,
        upload_max: u64,
    ) -> Result<UploadLinkLookup, SessionError> {
        let records = self.find_id(IdKind::UploadTag, tag).await?;
        let mut found = None;
        for (_, record) in records {
            let refused = with_entries(&record, |entries| {
                for entry in entries.iter().filter(|entry| entry_tag(entry) == Some(tag)) {
                    let Some(link) = UploadLink::from_entry(entry, upload_max) else {
                        return true;
                    };
                    match &found {
                        Some(previous) if previous != &link => return true,
                        Some(_) => {}
                        None => found = Some(link),
                    }
                }
                false
            });
            if refused {
                return Ok(UploadLinkLookup::Refused);
            }
        }
        Ok(found.map_or(UploadLinkLookup::Absent, UploadLinkLookup::Found))
    }
}
