use std::{collections::BTreeMap, fs, path::PathBuf};

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::{Frame, FrameType};

#[derive(Clone, Debug, Serialize)]
pub(super) struct Sample {
    pub case: &'static str,
    pub caller: &'static str,
    pub method: &'static str,
    pub params: Value,
    pub frame: &'static str,
    pub body: String,
}

impl Sample {
    pub fn from_frame(
        case: &'static str,
        caller: &'static str,
        method: &'static str,
        params: Value,
        frame: Frame,
    ) -> Self {
        let kind = match frame.header.ty {
            FrameType::Response => "response",
            FrameType::Error => "error",
            other => panic!("{method}: expected a reply frame, got {other:?}"),
        };
        Self {
            case,
            caller,
            method,
            params,
            frame: kind,
            body: String::from_utf8(frame.body.to_vec()).expect("UTF-8 reply"),
        }
    }

    pub fn value(&self) -> Value {
        serde_json::from_str(&self.body).expect("JSON reply")
    }

    pub fn result(&self) -> Value {
        self.value()["result"].clone()
    }

    pub fn has_error(&self, code: &str) -> bool {
        self.frame == "error" && self.value()["code"] == code
    }
}

type Exchanges = BTreeMap<&'static str, BTreeMap<&'static str, Vec<Sample>>>;

#[derive(Default)]
pub(super) struct Outcomes {
    // Keep the frame body as a string so that decoding the file gives the original wire bytes.
    exchanges: Exchanges,
    mismatches: Vec<String>,
    observations: Vec<String>,
}

impl Outcomes {
    pub fn record(&mut self, exchange: &'static str, chat: &'static str, sample: Sample) {
        self.exchanges
            .entry(exchange)
            .or_default()
            .entry(chat)
            .or_default()
            .push(sample);
    }

    pub fn check(&mut self, rule: &str, chat: &str, holds: bool, replies: &[&Sample]) {
        if !holds {
            self.mismatches.push(format!(
                "{rule} ({chat}): {}",
                serde_json::to_string(replies).expect("encode evidence")
            ));
        }
    }

    pub fn observe(&mut self, rule: &str, chat: &str, holds: bool, replies: &[&Sample]) {
        if !holds {
            self.observations.push(format!(
                "{rule} ({chat}): {}",
                serde_json::to_string(replies).expect("encode comparison evidence")
            ));
        }
    }

    /// Writes the recorded answers to `folder` below the samples folder and checks them.
    pub fn finish(self, folder: &str) {
        // Write the evidence before checking the aggregate so one mismatch cannot hide another.
        if let Some(dir) = std::env::var_os("BROCA_RESTORE_OUTCOME_SAMPLES") {
            let dir = PathBuf::from(dir).join(folder);
            fs::create_dir_all(&dir).expect("create outcome directory");
            let mut bytes = serde_json::to_vec_pretty(&self.exchanges).expect("encode outcomes");
            bytes.push(b'\n');
            fs::write(dir.join("outcomes.json"), &bytes).expect("write outcomes");
            fs::write(
                dir.join("SHA256SUMS"),
                format!("{:x}  outcomes.json\n", Sha256::digest(&bytes)),
            )
            .expect("write sample checksum");
        }
        write_evidence(&format!("mismatches-{folder}.json"), &self.mismatches);
        write_evidence(&format!("observations-{folder}.json"), &self.observations);
        self.assert_checks();
    }

    fn assert_checks(&self) {
        assert!(
            self.mismatches.is_empty(),
            "{} outcome mismatches:\n{}",
            self.mismatches.len(),
            self.mismatches.join("\n")
        );
    }
}

pub(super) fn write_evidence(name: &str, value: &impl Serialize) {
    if let Some(dir) = std::env::var_os("BROCA_RESTORE_OUTCOME_SAMPLES") {
        let evidence = PathBuf::from(dir).join("evidence");
        fs::create_dir_all(&evidence).expect("create evidence directory");
        fs::write(
            evidence.join(name),
            serde_json::to_vec_pretty(value).expect("encode diagnostic evidence"),
        )
        .expect("write diagnostic evidence");
    }
}
