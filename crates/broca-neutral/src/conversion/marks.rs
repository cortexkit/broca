//! `EntryFacts::imported_display`: what a harness records about a message and no other stored
//! field holds.

use std::collections::{BTreeMap, BTreeSet};

use broca_protocol::content::{ContentBlock, Message};
use broca_protocol::json::Json;
use broca_session_store::imported_display::{check, Member};
use broca_session_store::record::{EntryFacts, RideNotice, TurnFacts};
use serde_json::{json, Map, Value};

use super::ClosedRow;
use crate::normalize::unsupported;
use crate::ConvertError;

#[derive(Default)]
pub(super) struct Marks {
    members: Map<String, Value>,
    /// The items of `tools`, by block position.
    tools: BTreeMap<usize, Map<String, Value>>,
}

impl Marks {
    pub fn set(&mut self, member: Member, value: Value) {
        self.members.insert(member.as_str().into(), value);
    }

    pub fn set_tool(&mut self, block: usize, name: &str, value: Value) {
        self.tools
            .entry(block)
            .or_default()
            .insert(name.into(), value);
    }

    pub fn add_file_name(&mut self, block: usize, name: &str) {
        let names = self
            .members
            .entry(Member::FileNames.as_str())
            .or_insert_with(|| json!([]));
        let names = names.as_array_mut().expect("this function made the array");
        names.push(json!({"part": block, "name": name}));
    }

    /// The value to store, checked against the closed list of members.
    pub fn finish(
        mut self,
        ordinal: u64,
        message: &Message,
        turn: Option<&TurnFacts>,
        notices: &[RideNotice],
    ) -> Result<Option<Box<Json>>, ConvertError> {
        if !self.tools.is_empty() {
            let items = self.tools.into_iter().map(|(block, mut item)| {
                item.insert("part".into(), json!(block));
                Value::Object(item)
            });
            self.members
                .insert(Member::Tools.as_str().into(), items.collect());
        }
        if self.members.is_empty() {
            return Ok(None);
        }
        let text = Value::Object(self.members).to_string();
        let value = check(&text, message, turn, notices)
            .map_err(|error| unsupported(ordinal, error.to_string()))?;
        Ok(Some(Box::new(value)))
    }

    /// The stored value of a message. It is checked again, so that a member this version doesn't
    /// know is refused rather than left out.
    pub fn read(
        ordinal: u64,
        message: &Message,
        turn: Option<&TurnFacts>,
        facts: &EntryFacts,
    ) -> Result<Self, ConvertError> {
        let Some(stored) = facts.imported_display.as_deref() else {
            return Ok(Self::default());
        };
        check(stored.text(), message, turn, &facts.notices)
            .map_err(|error| unsupported(ordinal, error.to_string()))?;
        let Value::Object(mut members) = stored.parse() else {
            return Ok(Self::default());
        };
        let mut tools = BTreeMap::new();
        if let Some(Value::Array(items)) = members.remove(Member::Tools.as_str()) {
            for item in items {
                if let Value::Object(item) = item {
                    let block = item["part"].as_u64().unwrap_or_default() as usize;
                    tools.insert(block, item);
                }
            }
        }
        Ok(Self { members, tools })
    }

    pub fn get(&self, member: Member) -> Option<&Value> {
        self.members.get(member.as_str())
    }

    pub fn tool(&self, block: usize, name: &str) -> Option<&Value> {
        self.tools.get(&block)?.get(name)
    }

    pub fn provider_executed(&self, block: usize) -> bool {
        self.tool(block, "provider_executed").is_some()
    }

    pub fn listed(&self) -> bool {
        self.get(Member::Listed).is_none()
    }

    pub fn numbers_unknown(&self) -> bool {
        self.get(Member::NumbersUnknown).is_some()
    }

    pub fn omits(&self, block: usize) -> bool {
        let omitted = self.get(Member::Omitted).and_then(Value::as_array);
        omitted.is_some_and(|all| all.contains(&json!(block)))
    }

    /// The parts that were never in the message, by their ids.
    pub fn left_out(&self) -> BTreeSet<String> {
        let blocks = self.get(Member::LeftOut).and_then(Value::as_array);
        let blocks = blocks.into_iter().flatten();
        blocks.map(ToString::to_string).collect()
    }

    pub fn file_name(&self, block: usize) -> Option<&str> {
        let names = self.get(Member::FileNames)?.as_array()?;
        let named = names.iter().find(|file| file["part"] == json!(block))?;
        named["name"].as_str()
    }

    /// The stored format of the result in block `block` of `row`, where the block itself doesn't
    /// say it.
    pub fn format_of(row: &ClosedRow<'_>, block: usize) -> Result<Option<String>, ConvertError> {
        debug_assert!(matches!(
            row.message.content[block],
            ContentBlock::ToolResult(_)
        ));
        let ordinal = row.facts.ordinal;
        let marks = Self::read(ordinal, row.message, row.turn, row.facts)?;
        let format = marks.tool(block, "output_format").and_then(Value::as_str);
        Ok(format.map(str::to_owned))
    }
}
