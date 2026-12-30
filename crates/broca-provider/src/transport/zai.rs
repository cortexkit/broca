//! What the transport recognises in the refusals of Z.ai's GLM Coding Plan, sold in China by
//! Zhipu's BigModel platform: a plan allowance used up until a stated time, and a plan or balance
//! that needs paying. Both answer HTTP 429 like an ordinary rate limit, told apart by a numeric
//! code. The codes and sentences are in the platforms' published error tables,
//! https://docs.z.ai/api-reference/api-code and https://docs.bigmodel.cn/cn/api/api-code; live
//! wording that differs from them stands below with a link to the public report that quotes it.

use std::time::{Duration, SystemTime};

use broca_protocol::error::{
    ErrorClass, ProviderError, ACCOUNT_LIMIT_EXHAUSTED, BILLING_EXHAUSTED,
};
use serde_json::Value;

use crate::spec::WireFamilyId;

const FIVE_HOUR: Option<&str> = Some("five_hour");
const SEVEN_DAY: Option<&str> = Some("seven_day");

/// The opening of a used-up allowance's sentence and the window it names. The first match counts.
type Walls = &'static [(&'static str, Option<&'static str>)];

fn walls(code: &str) -> Walls {
    match code {
        // The live Chinese sentence: https://github.com/earendil-works/pi/issues/11537
        "1308" => &[
            ("Usage limit reached for 5 hour.", FIVE_HOUR),
            ("已达到 5 小时的使用上限", FIVE_HOUR),
            ("Usage limit reached for ", None),
            ("已达到 ", None),
        ],
        // Weekly and monthly allowances share this code and its sentence.
        "1310" => &[
            ("Weekly/Monthly Limit Exhausted.", None),
            ("您已达到每周/每月使用上限", None),
        ],
        // The same allowances for accounts that may buy more, and can't at the moment.
        "1316" | "1318" | "1320" => &[
            ("Usage limit reached for the past 5 hours.", FIVE_HOUR),
            ("已达到 5 小时使用上限", FIVE_HOUR),
        ],
        "1317" | "1319" | "1321" => &[
            ("Usage limit reached for the past 7 days.", SEVEN_DAY),
            ("已达到 7 天使用上限", SEVEN_DAY),
        ],
        _ => &[],
    }
}

/// The openings of the refusals that end only when someone pays.
fn unpaid(code: &str) -> &'static [&'static str] {
    match code {
        // No balance. The second Chinese sentence is a live one:
        // https://www.aifreeapi.com/zh/posts/glm-coding-plan-429
        "1113" => &[
            "Insufficient balance or no resource package.",
            "您的账户已欠费",
            "余额不足或无可用资源包",
        ],
        "1309" => &[
            "Your GLM Coding Plan package has expired",
            "您的 GLM Coding Plan 套餐已到期",
        ],
        "1314" => &["Your enterprise package has expired.", "您的企业套餐已失效"],
        _ => &[],
    }
}

/// The typed error for a used-up plan allowance or an unpaid plan. `None` for every other answer,
/// the platform's short rate limits (codes 1302 and 1305) among them, which keep their class and
/// their retries. Both the code and the opening of its sentence must match: the code alone is only
/// a number, which another provider may use for something else.
pub(super) fn plan_refusal(
    family: WireFamilyId,
    status: u16,
    body: &str,
    now: SystemTime,
    error: &ProviderError,
) -> Option<ProviderError> {
    if status != 429
        || !matches!(
            family,
            WireFamilyId::OpenAiChat | WireFamilyId::AnthropicMessages
        )
    {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    let detail = body.get("error")?;
    let field = |name: &str| detail.get(name).and_then(Value::as_str);
    let code = field("code").or_else(|| field("type"))?;
    let sentence = sentence(field("message")?, code);
    if let Some((_, window)) = walls(code)
        .iter()
        .find(|(opening, _)| sentence.starts_with(opening))
    {
        let resets_at_ms = reset(sentence, *window, now);
        return Some(ProviderError {
            refusal: None,
            class: ErrorClass::Transient,
            provider_code: Some(ACCOUNT_LIMIT_EXHAUSTED.to_owned()),
            // The platform documents no Retry-After, so one isn't taken for the reset.
            retry_after_secs: None,
            resets_at_ms,
            resets_at_source: resets_at_ms.map(|_| "body".to_owned()),
            limit_window: window.map(Into::into),
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            ..error.clone()
        });
    }
    unpaid(code)
        .iter()
        .any(|opening| sentence.starts_with(opening))
        .then(|| ProviderError {
            refusal: None,
            class: ErrorClass::Permanent,
            provider_code: Some(BILLING_EXHAUSTED.to_owned()),
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            ..error.clone()
        })
}

/// The sentence of a message. The Anthropic-format endpoint wraps it as
/// `[1308][<sentence>][<request id>]` (https://github.com/pingdotgg/t3code/issues/49653).
fn sentence<'a>(message: &'a str, code: &str) -> &'a str {
    message
        .strip_prefix('[')
        .and_then(|rest| rest.strip_prefix(code))
        .and_then(|rest| rest.strip_prefix("]["))
        .map_or(message, |rest| {
            rest.split_once(']').map_or(rest, |(sentence, _)| sentence)
        })
}

/// What stands before the reset time in each of the sentences above.
const RESET_LEADS: [&str; 3] = ["Your limit will reset at ", " Resets at ", "您的限额将在 "];

/// How far past the end of the named window a reset may lie, for clocks that disagree.
const CLOCK_SKEW: Duration = Duration::from_secs(5 * 60);
const HOUR: Duration = Duration::from_secs(60 * 60);

/// The reset a refusal states, as `2026-12-06 07:54:52` without a time zone.
///
/// It is China's time, UTC+8 all year. Two live five-hour answers show it, each by a request id
/// that begins with the platform's own clock:
/// https://github.com/pingdotgg/t3code/issues/49653 (04:04:00 in an answer from 20:04:01 UTC) and
/// https://github.com/diegosouzapw/OmniRoute/issues/14479 (15:30:33, logged at 07:30:32 UTC). The
/// weekly sentence comes with the same kind of request id
/// (https://github.com/yetone/magpie/issues/3013).
///
/// A time that isn't ahead of `now`, or lies beyond the end of the window the refusal names, can't
/// have been read right: the wall then has no reset time, as when the sentence states none.
fn reset(sentence: &str, window: Option<&str>, now: SystemTime) -> Option<u64> {
    let stamp = RESET_LEADS
        .iter()
        .find_map(|lead| sentence.split_once(lead))
        .and_then(|(_, rest)| rest.get(..19))?;
    let reset =
        chrono::DateTime::parse_from_rfc3339(&format!("{}+08:00", stamp.replacen(' ', "T", 1)))
            .ok()?;
    let reset = u64::try_from(reset.timestamp_millis()).ok()?;
    let longest = match window {
        Some("five_hour") => HOUR * 5,
        Some("seven_day") => HOUR * 24 * 7,
        // A code shared by weekly and monthly allowances, or a window the table leaves open.
        _ => HOUR * 24 * 31,
    };
    let now_ms = super::system_time_millis(now);
    let latest = super::system_time_millis(now + longest + CLOCK_SKEW);
    (now_ms < reset && reset <= latest).then_some(reset)
}
