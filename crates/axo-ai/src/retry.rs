//! Terminal provider-failure classification; sleeping and attempt ownership belong to callers.
use std::sync::LazyLock;

use regex::Regex;

use crate::{AssistantMessage, StopReason};

static EXCLUDED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        "(?i)GoUsageLimitError|FreeUsageLimitError|Monthly usage limit reached|available balance|",
        "insufficient_quota|out of budget|quota exceeded|billing|",
        "subscription_sharing_usage_limit_exceeded|subscription_sharing_workplace_individual_usage_limit_exceeded|",
        r#""code"\s*:\s*"?1308(?:$|[^0-9])|reached (?:your monthly|today's) .*?(?:allowance|limit)|"#,
        "Monthly Google AI Ultra allowance reached|is not available on the Google AI Ultra plan"
    )).expect("valid retry exclusions")
});

/// Whether the text names a billing or quota failure that retrying cannot fix.
pub(crate) fn is_excluded(text: &str) -> bool {
    EXCLUDED.is_match(text)
}

static AUTH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new("(?i)api[ _]key|unauthorized|authentication|credentials")
        .expect("valid authentication patterns")
});

/// Whether authentication, billing, or quota failure makes a response fatal.
pub fn is_fatal_error(message: &AssistantMessage) -> bool {
    let failure = message.failure.as_ref();
    if failure.is_some_and(|failure| matches!(failure.status, Some(401 | 403))) {
        return true;
    }
    let diagnostic = message.error_message.as_deref().unwrap_or_default();
    let code = failure
        .and_then(|failure| failure.code.as_deref())
        .unwrap_or_default();
    is_excluded(diagnostic) || is_excluded(code) || AUTH.is_match(diagnostic) || AUTH.is_match(code)
}

static TRANSIENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)overloaded|server_busy|servers are currently busy|currently experiencing high demand|model is at capacity|admission ceiling|rate.?limit|too many requests|^throttling error:|rate increased too quickly|",
        r"(?:^|[^a-z0-9])(?:429|500|502|503|504|520|524|525)(?:$|[^a-z0-9])|service.?(?:is.?)?(?:temporarily.?)?unavailable|provider.?(?:is.?)?temporarily.?unavailable|server.?error|internal.?error|",
        r"provider.?returned.?(?:an.?)?error|exceeded request buffer limit while retrying upstream|unable to forward upstream|upstream.?request.?failed|upstream_stream_read_error|stream was interrupted|http/?2 stream failed|upstream.?sse.?stream.?failed|",
        r#""type"\s*:\s*"api_error"|"#,
        r"network.?error|connection.?error|connection.?refused|connection.?lost|connection.?closed|connection reset by peer|other side closed|fetch failed|request to \S+ failed, reason:|getaddrinfo|(?:^|[^a-z0-9_])(?:ECONNRESET|ECONNABORTED|ECONNREFUSED|ETIMEDOUT|EPIPE)(?:$|[^a-z0-9_])|ENOTFOUND|EAI_AGAIN|upstream.?connect|reset before headers|socket hang up|socket connection was closed|timed? out|timeout|terminated|",
        r"websocket.?closed|websocket.?error|websocket.?connection.?limit.?reached|ended without|stream ended before message_stop|stream ended before a terminal response event|http2 request did not get a response|stream disconnected before completion|pending stream has been canceled|retry delay|",
        r"provider finish_reason: error|provider stopped with: error|provider stopped with: malformed_response|returned an empty response|stopped before completing the response|",
        r"cut short after the reply had begun|ended the response before it was complete|connection to the provider was reset|reported a failure while generating the response|repeat the request later|",
        r"you can retry your request|try your request again|please retry your request|ResourceExhausted|subscription_sharing_usage_unavailable|subscription_sharing_user_unavailable"
    )).expect("valid retry patterns")
});

pub fn is_retryable_error(message: &AssistantMessage) -> bool {
    if message.stop_reason != StopReason::Error {
        return false;
    }
    let diagnostic = message.error_message.as_deref().unwrap_or_default();
    let failure = message.failure.as_ref();
    let code = failure
        .and_then(|failure| failure.code.as_deref())
        .unwrap_or_default();
    if is_excluded(diagnostic)
        || is_excluded(code)
        || failure.is_some_and(|failure| failure.should_retry == Some(false))
    {
        return false;
    }
    TRANSIENT.is_match(diagnostic)
        || TRANSIENT.is_match(code)
        || failure.is_some_and(|failure| {
            matches!(
                failure.status,
                Some(429 | 500 | 502 | 503 | 504 | 520 | 524 | 525)
            ) || failure.should_retry == Some(true)
        })
}
