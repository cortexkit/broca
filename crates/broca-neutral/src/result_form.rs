//! What a stored result says beside its text and files: how much of it was cut, and the order of its
//! texts and files where one text doesn't simply come first.

use broca_protocol::content::{ToolOutput, ToolOutputPart, ToolResult};

use crate::{ResultForm, ResultItem};

/// What `result` holds that its call's part `part` has no place for, or `None` for most results.
pub fn result_form(part: &str, result: &ToolResult) -> Option<ResultForm> {
    let mut order = Vec::new();
    if let ToolOutput::Parts { parts } = &result.output {
        let items = parts.iter().enumerate();
        order.extend(items.map(|(at, part)| match part {
            ToolOutputPart::Text { text } => ResultItem::Text(text.as_str().into()),
            ToolOutputPart::Media { .. } => ResultItem::File(at.to_string()),
        }));
    }
    if is_plain(&order) {
        order.clear();
    }
    let form = ResultForm {
        part: part.to_owned(),
        cut: result.cut,
        order,
    };
    (!form.is_empty()).then_some(form)
}

/// Whether a tool part has these items as they are: one text, if any, and then the files. An empty
/// text beside files isn't stored in that form, so it has to be named.
pub(crate) fn is_plain(order: &[ResultItem]) -> bool {
    let rest = match order {
        [ResultItem::Text(text), rest @ ..] if !text.is_empty() || rest.is_empty() => rest,
        all => all,
    };
    rest.iter().all(|item| matches!(item, ResultItem::File(_)))
}

impl ResultForm {
    pub(crate) fn is_empty(&self) -> bool {
        self.cut.is_none() && self.order.is_empty()
    }
}
