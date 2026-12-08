//! Plain-text projection of a snapcompact archive edge. In older archives the edge
//! may cut through an inline data URL; keep its descriptor, not the base64 fragment.

pub(super) fn plain(source: &str) -> String {
    let text = source.replace(['\u{e}', '\u{f}'], "").replace('█', "\n");
    let lower = text.to_ascii_lowercase();
    if !lower.contains(";base64,") {
        return text;
    }
    let mut out = String::new();
    let mut emitted = 0;
    let mut search = 0;
    while let Some(start) = lower[search..].find("data:").map(|offset| search + offset) {
        let mime_start = start + "data:".len();
        search = mime_start;
        let Some((mime_end, payload_start)) = mime_bounds(&lower, mime_start) else {
            continue;
        };
        let (payload_end, b64_chars) = payload_extent(&text, payload_start);
        let after = &text[payload_end..];
        let closer = after
            .trim_start_matches(char::is_whitespace)
            .starts_with(')');
        let end = if closer {
            text.len() - after.trim_start_matches(char::is_whitespace).len() + 1
        } else {
            payload_end
        };
        let prefix = &text[emitted..start];
        let opener = if closer {
            markdown_opener(prefix)
        } else {
            None
        };
        out.push_str(&prefix[..opener.unwrap_or(prefix.len())]);
        out.push_str(&format!(
            "[data URL omitted: {}, {b64_chars} base64 chars]",
            &text[mime_start..mime_end]
        ));
        if closer && opener.is_none() {
            out.push_str(&text[payload_end..end]);
        }
        emitted = end;
        search = end;
    }
    out.push_str(&text[emitted..]);
    out
}

fn mime_bounds(lower: &str, start: usize) -> Option<(usize, usize)> {
    let bytes = lower.as_bytes();
    if !bytes.get(start)?.is_ascii_alphabetic() {
        return None;
    }
    let mime_char = |c: u8| c.is_ascii_alphanumeric() || b"_.+-".contains(&c);
    let mut end = start + span(&bytes[start..], mime_char);
    if bytes.get(end) != Some(&b'/') {
        return None;
    }
    end += 1;
    let subtype = span(&bytes[end..], mime_char);
    if subtype == 0 {
        return None;
    }
    end += subtype;
    loop {
        if lower[end..].starts_with(";base64,") {
            return Some((end, end + ";base64,".len()));
        }
        if bytes.get(end) != Some(&b';') {
            return None;
        }
        end += 1;
        let token = |c: u8| c.is_ascii_alphanumeric() || b"_!#$%&'*+.^|~-".contains(&c);
        let key = span(&bytes[end..], token);
        end += key;
        if key == 0 || bytes.get(end) != Some(&b'=') {
            return None;
        }
        end += 1;
        let value = span(&bytes[end..], token);
        if value == 0 {
            return None;
        }
        end += value;
    }
}

fn span(bytes: &[u8], predicate: impl Fn(u8) -> bool) -> usize {
    bytes
        .iter()
        .copied()
        .take_while(|byte| predicate(*byte))
        .count()
}

fn payload_extent(text: &str, start: usize) -> (usize, usize) {
    let b64 = |c: u8| c.is_ascii_alphanumeric() || b"+/=".contains(&c);
    let len = span(&text.as_bytes()[start..], b64);
    let after = &text[start + len..];
    let fragment = after.trim_start_matches(char::is_whitespace);
    if let Some((skipped, tail)) = marker(fragment) {
        let tail = tail.trim_start_matches(char::is_whitespace);
        let rem = span(tail.as_bytes(), b64);
        return (
            text.len() - tail.len() + rem,
            len.saturating_add(skipped).saturating_add(rem),
        );
    }
    (start + len, len)
}

fn marker(text: &str) -> Option<(usize, &str)> {
    let inside = text
        .strip_prefix("[…")
        .or_else(|| text.strip_prefix("[..."))?;
    let digits = span(inside.as_bytes(), |byte| byte.is_ascii_digit());
    let skipped = inside[..digits].parse().ok()?;
    let tail = inside[digits..].strip_prefix("ch elided")?;
    Some((
        skipped,
        tail.strip_prefix("…]")
            .or_else(|| tail.strip_prefix("...]"))?,
    ))
}

fn markdown_opener(prefix: &str) -> Option<usize> {
    let label = prefix
        .trim_end_matches(char::is_whitespace)
        .strip_suffix("](")?;
    let start = label.rfind([']', '\n']).map_or(0, |index| index + 1);
    let open = start + label[start..].find('[')?;
    Some(if open > 0 && label.as_bytes()[open - 1] == b'!' {
        open - 1
    } else {
        open
    })
}
