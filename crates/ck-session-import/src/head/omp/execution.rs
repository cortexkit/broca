use std::fmt::Write as _;

use serde_json::Value;

use super::context::truthy;
use super::mapping::text;

pub(super) fn render(source: &Value) -> String {
    let python = source["role"] == "pythonExecution";
    let mut rendered = if python {
        format!("Ran Python:\n```python\n{}\n```\n", text(&source["code"]))
    } else {
        format!("Ran `{}`\n", text(&source["command"]))
    };
    let output = text(&source["output"]);
    if output.is_empty() {
        rendered.push_str("(no output)");
    } else {
        if python {
            rendered.push_str("Output:\n");
        }
        let _ = write!(rendered, "```\n{output}\n```");
    }
    if truthy(&source["cancelled"]) {
        rendered.push_str(if python {
            "\n\n(execution cancelled)"
        } else {
            "\n\n(command cancelled)"
        });
    } else if let Some(exit) = source["exitCode"].as_i64().filter(|exit| *exit != 0) {
        if python {
            let _ = write!(rendered, "\n\nExecution failed with code {exit}");
        } else {
            let _ = write!(rendered, "\n\n[exit code {exit}]");
        }
    }
    // The bash and Python runners persist the output truncation notice, including
    // an optional reference to the original spill. Render it, but never read the spill.
    if let Some(notice) = truncation_notice(&source["meta"]["truncation"]) {
        let _ = write!(rendered, "\n\n[{notice}]");
    }
    rendered
}

fn truncation_notice(meta: &Value) -> Option<String> {
    let total_lines = meta["totalLines"].as_u64()?;
    let output_lines = meta["outputLines"].as_u64()?;
    let output_bytes = meta["outputBytes"].as_u64()?;
    let total_bytes = meta["totalBytes"].as_u64()?;
    let shown = line_range(&meta["shownRange"]);
    let partial = truthy(&meta["partialLine"]);
    let middle = meta["direction"] == "middle";
    let mut notice = if middle {
        let bytes = meta["elidedBytes"]
            .as_u64()
            .unwrap_or(total_bytes.saturating_sub(output_bytes));
        let lines = meta["elidedLines"]
            .as_u64()
            .unwrap_or(total_lines.saturating_sub(output_lines));
        if let Some(((start, end), (tail_start, tail_end))) =
            line_range(&meta["headRange"]).zip(line_range(&meta["tailRange"]))
        {
            format!("Showing lines {start}-{end} and {tail_start}-{tail_end} of {total_lines}; {} middle line{} ({}) elided", super::summary::grouped(lines), plural(lines), display_bytes(bytes))
        } else if bytes > 0 {
            format!(
                "Showing head and tail bytes of {} line{}; {} elided",
                super::summary::grouped(total_lines),
                plural(total_lines),
                display_bytes(bytes)
            )
        } else {
            format!(
                "Showing {} of {total_lines} lines; middle elided",
                output_lines.min(total_lines)
            )
        }
    } else if partial {
        format!(
            "Showing line {} (partial, {} of {}) of {total_lines}",
            shown.map_or(1, |(start, _)| start),
            display_bytes(output_bytes),
            display_bytes(total_bytes)
        )
    } else {
        let mut notice = if let Some((start, end)) = shown.filter(|&(start, end)| start <= end) {
            format!("Showing lines {start}-{end} of {total_lines}")
        } else {
            format!("Showing {output_lines} of {total_lines} lines")
        };
        if meta["truncatedBy"] == "bytes" {
            let _ = write!(
                notice,
                " ({} limit)",
                display_bytes(meta["maxBytes"].as_u64().unwrap_or(output_bytes))
            );
        }
        notice
    };
    if let Some(offset) = meta["nextOffset"].as_u64().filter(|_| middle || !partial) {
        let _ = write!(notice, ". Use :{offset}- to continue");
    }
    if let Some(artifact) = meta["artifactId"].as_str() {
        if let Some(elided) = meta["artifactElidedBytes"]
            .as_u64()
            .filter(|elided| *elided > 0)
        {
            let _ = write!(notice, ". Read local://{artifact}.log for a head/tail sample of the output; {} from its middle was not saved", display_bytes(elided));
        } else {
            let _ = write!(notice, ". Read local://{artifact}.log for full output");
        }
    }
    Some(notice)
}

fn line_range(value: &Value) -> Option<(u64, u64)> {
    Some((value["start"].as_u64()?, value["end"].as_u64()?))
}

fn plural(count: u64) -> &'static str {
    if count == 1 {
        ""
    } else {
        "s"
    }
}

fn display_bytes(bytes: u64) -> String {
    match bytes {
        0..1024 => format!("{bytes}B"),
        1024..1_048_576 => format!("{:.1}KB", bytes as f64 / 1024.0),
        1_048_576..1_073_741_824 => format!("{:.1}MB", bytes as f64 / 1_048_576.0),
        _ => format!("{:.1}GB", bytes as f64 / 1_073_741_824.0),
    }
}
