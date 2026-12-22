//! Transient summary requests; persistence and operation ownership stay in SessionHooks.
use std::borrow::Cow;
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::estimate::{estimate_message_tokens, estimate_text_tokens};
use axo_ai::{
    CacheRetention, Message, Model, SimpleStreamOptions, StopReason, Streamer, SystemMessage,
    TextBlock, ThinkingLevel, ToolChoice, Transcript, Usage,
};
use indexmap::IndexMap;
use tokio_util::sync::CancellationToken;

use super::TokenScale;
use crate::config::{PromptOverride, RetrySettings, SummaryRequest};
use crate::context::Diagnostic;
use crate::context::conversation::{lowered, serialize, user};
use crate::context::prompt::{escape_wrappers, required_prompt};
use crate::oneshot::{Failure, OneShot};
use crate::session::{DriverCompleteRequest, SessionDriverFactory};
use crate::{Error, SessionEvent};

const TOO_LARGE: &str = "Separate compaction cannot fit this model's context window. Rewind to an earlier point in the session and compact there.";
const NOT_FINISHED: &str = "Summary response must finish normally without tool calls";
const NOT_SMALLER: &str =
    "Summary is empty, exceeds its output allowance, or does not shrink the replaced content";

/// The format template, then the user's focus when there is one. The focus sits outside
/// the data tags: it is an instruction, unlike the conversation it steers.
fn with_focus<'a>(template: &'a str, focus: Option<&str>) -> Cow<'a, str> {
    match focus {
        Some(focus) => Cow::Owned(format!(
            "{template}\n\nFocus from the user: {focus}\nGive it priority, but keep every section of the format."
        )),
        None => Cow::Borrowed(template),
    }
}

/// Summarizer instructions: bundled defaults, each replaceable by a `<NAME>.md` prompt file.
#[derive(Debug)]
pub(crate) struct SummaryPrompts {
    /// `SUMMARY.md`: the role and rules every summary request carries.
    rules: String,
    /// `COMPACTION.md`: the first checkpoint.
    initial: String,
    /// `COMPACTION_UPDATE.md`: a checkpoint replacing a previous one.
    update: String,
    /// `COMPACTION_SPLIT_TURN.md`: the summarized start of a turn whose rest is kept.
    split_turn: String,
    /// `BRANCH_SUMMARY.md`: an abandoned branch.
    branch: String,
}

impl SummaryPrompts {
    /// Takes each prompt from the session's trimmed overrides. An empty override would
    /// make every summary fail, so it is reported and the bundled prompt is kept.
    pub(crate) fn load(
        prompts: &IndexMap<String, PromptOverride>,
        name: &str,
    ) -> (Self, Vec<Diagnostic>) {
        let mut diagnostics = Vec::new();
        let mut load = |name: &str, bundled: &str| {
            required_prompt(prompts, name, "summary", bundled, &mut diagnostics)
        };
        let prompts = Self {
            rules: load(
                "SUMMARY",
                &include_str!("../../prompts/SUMMARY.md").replace("{name}", name),
            ),
            initial: load("COMPACTION", include_str!("../../prompts/COMPACTION.md")),
            update: load(
                "COMPACTION_UPDATE",
                include_str!("../../prompts/COMPACTION_UPDATE.md"),
            ),
            split_turn: load(
                "COMPACTION_SPLIT_TURN",
                include_str!("../../prompts/COMPACTION_SPLIT_TURN.md"),
            ),
            branch: load(
                "BRANCH_SUMMARY",
                include_str!("../../prompts/BRANCH_SUMMARY.md"),
            ),
        };
        (prompts, diagnostics)
    }
}

#[derive(Debug)]
pub(crate) struct SummaryInput {
    pub history: Vec<AgentMessage>,
    pub live_prefix: Vec<AgentMessage>,
    pub withheld_systems: Vec<SystemMessage>,
    pub turn_prefix: Vec<AgentMessage>,
    pub previous_summary: Option<String>,
    pub replaced_tokens: u64,
    pub history_tokens: u64,
    pub prefix_tokens: u64,
}

impl SummaryInput {
    pub(crate) fn is_empty(&self) -> bool {
        self.history.is_empty() && self.turn_prefix.is_empty()
    }

    /// Prompts for separate requests: the history, and the summarized start of a turn whose
    /// rest is kept. Either is absent when it has nothing to cover.
    fn prompts(
        &self,
        prompts: &SummaryPrompts,
        focus: Option<&str>,
    ) -> (Option<String>, Option<String>) {
        let history = lowered(&self.history);
        let history = (!history.is_empty()).then(|| {
            separate_prompt(
                &history,
                self.previous_summary.as_deref(),
                &self.instructions(prompts, focus),
            )
        });
        let split_turn = (!self.turn_prefix.is_empty()).then(|| {
            separate_prompt(
                &lowered(&self.turn_prefix),
                None,
                // The split turn can be all the new content (pi #11058), so it gets the focus too.
                &with_focus(&prompts.split_turn, focus),
            )
        });
        (history, split_turn)
    }

    fn instructions<'a>(&self, prompts: &'a SummaryPrompts, focus: Option<&str>) -> Cow<'a, str> {
        with_focus(
            if self.previous_summary.is_some() {
                &prompts.update
            } else {
                &prompts.initial
            },
            focus,
        )
    }

    /// Joins the answers to both prompts into the checkpoint's text.
    fn combine(&self, history: Option<String>, split_turn: Option<&str>) -> String {
        let mut text = history
            .or_else(|| self.previous_summary.clone())
            .unwrap_or_else(|| "No prior history.".to_owned());
        if let Some(split_turn) = split_turn {
            text.push_str("\n\n---\n\n**Turn Context (split turn):**\n\n");
            text.push_str(split_turn);
        }
        text
    }
}

/// The backend that answers summary requests: the session's own.
pub(crate) enum Summarizer<'a> {
    Native(&'a dyn Streamer, &'a Model),
    Driver {
        factory: &'a dyn SessionDriverFactory,
        model_id: Option<String>,
    },
}

pub(crate) struct SummaryContext<'a> {
    pub summarizer: Summarizer<'a>,
    pub thinking: Option<ThinkingLevel>,
    pub session_id: &'a str,
    /// Whether a summary that is not smaller than what it replaces is rejected.
    pub must_shrink: bool,
    pub reply: u64,
    pub scale: TokenScale,
    pub prompts: &'a SummaryPrompts,
    pub retry: RetrySettings,
    pub events: &'a tokio::sync::broadcast::Sender<Arc<SessionEvent>>,
}

#[derive(Debug)]
pub(crate) struct GeneratedSummary {
    pub text: String,
    pub usage: Usage,
}

#[derive(Debug)]
pub(crate) struct SummaryFailure {
    pub message: String,
    pub usage: Usage,
    pub fatal: bool,
    pub aborted: bool,
}

impl SummaryFailure {
    pub(crate) fn into_error(self) -> Error {
        if self.aborted {
            Error::MaintenanceAborted
        } else {
            Error::Compaction(self.message)
        }
    }

    fn new(message: impl Into<String>, fatal: bool) -> Self {
        Self {
            message: message.into(),
            usage: Usage::default(),
            fatal,
            aborted: false,
        }
    }
    fn aborted() -> Self {
        Self {
            aborted: true,
            ..Self::new("Maintenance aborted", true)
        }
    }
}

/// The user prompt of a separate summary request; the rules travel as its system prompt.
fn separate_prompt(messages: &[Message], previous: Option<&str>, instructions: &str) -> String {
    let mut text = format!("<conversation>\n{}\n</conversation>", serialize(messages));
    if let Some(previous) = previous {
        text.push_str(&format!(
            "\n\n<previous-summary>\n{}\n</previous-summary>",
            escape_wrappers(previous)
        ));
    }
    text.push_str("\n\n");
    text.push_str(instructions);
    text
}

#[allow(
    clippy::result_large_err,
    reason = "Keep the shared usage-bearing failure contract without a separate heap allocation"
)]
fn ceiling(
    context: &SummaryContext<'_>,
    model: &Model,
    transcript: &Transcript,
    live: bool,
) -> Result<u64, SummaryFailure> {
    let input = context.scale.apply(
        transcript
            .iter()
            .map(estimate_message_tokens)
            .fold(0u64, u64::saturating_add),
    );
    let output = model
        .context_window
        .saturating_sub(input)
        .saturating_sub(4096)
        .min(context.reply);
    if output == 0 {
        Err(SummaryFailure::new(
            if live {
                "Live compaction cannot fit this model's context window"
            } else {
                TOO_LARGE
            },
            !live,
        ))
    } else {
        Ok(output)
    }
}

#[allow(
    clippy::result_large_err,
    reason = "Failures retain billable usage inline; boxing adds an unnecessary allocation"
)]
async fn separate(
    context: &SummaryContext<'_>,
    prompt: String,
    replaced_tokens: u64,
    cancel: &CancellationToken,
) -> Result<GeneratedSummary, SummaryFailure> {
    let rules = &context.prompts.rules;
    let (factory, model_id) = match &context.summarizer {
        Summarizer::Native(streamer, model) => {
            let transcript = Transcript::new(vec![
                Message::System(SystemMessage {
                    content: vec![TextBlock {
                        text: rules.clone(),
                    }],
                    ..Default::default()
                }),
                user(prompt),
            ]);
            return request(
                context,
                (*streamer, model),
                transcript,
                false,
                replaced_tokens,
                cancel,
            )
            .await;
        }
        Summarizer::Driver { factory, model_id } => (factory, model_id),
    };
    let request = DriverCompleteRequest {
        system: Some(rules.clone()),
        prompt,
        model_id: model_id.clone(),
        thinking: context.thinking,
    };
    let answer = factory
        .complete(request, Arc::new(|_| {}), cancel.clone())
        .await;
    if cancel.is_cancelled() {
        let mut aborted = SummaryFailure::aborted();
        aborted.usage = answer.map(|answer| answer.usage).unwrap_or_default();
        return Err(aborted);
    }
    let answer = answer.map_err(|error| SummaryFailure::new(error.to_string(), false))?;
    if answer.text.trim().is_empty()
        || (context.must_shrink && estimate_text_tokens(&answer.text) >= replaced_tokens)
    {
        return Err(SummaryFailure {
            usage: answer.usage,
            ..SummaryFailure::new(NOT_SMALLER, false)
        });
    }
    Ok(GeneratedSummary {
        text: answer.text,
        usage: answer.usage,
    })
}

#[allow(
    clippy::result_large_err,
    reason = "Failures retain billable usage inline; boxing adds an unnecessary allocation"
)]
async fn request(
    context: &SummaryContext<'_>,
    (streamer, model): (&dyn Streamer, &Model),
    transcript: Transcript,
    live: bool,
    replaced_tokens: u64,
    cancel: &CancellationToken,
) -> Result<GeneratedSummary, SummaryFailure> {
    let output = ceiling(context, model, &transcript, live)?;
    let options = SimpleStreamOptions {
        thinking: context.thinking.unwrap_or_default(),
        max_tokens: Some(output),
        tool_choice: live.then_some(ToolChoice::None),
        session_id: Some(if live {
            context.session_id.to_owned()
        } else {
            uuid::Uuid::now_v7().to_string()
        }),
        // A one-shot Separate request is never sent again, so a cache write is wasted.
        cache_retention: if live {
            CacheRetention::Short
        } else {
            CacheRetention::None
        },
        ..Default::default()
    };
    let mut usage = Usage::default();
    let oneshot = OneShot {
        streamer,
        model,
        retry: &context.retry,
    };
    let sent = oneshot
        .send(
            &transcript,
            &options,
            cancel,
            &mut usage,
            &mut |_| {},
            &mut |retrying| {
                let _ = context.events.send(Arc::new(SessionEvent::Retry {
                    attempt: retrying.attempt,
                    delay_ms: retrying.delay.as_millis() as u64,
                    max_retries: context.retry.max_retries,
                    error: retrying.message.error_message.clone(),
                    failure: retrying.message.failure.clone(),
                }));
            },
        )
        .await;
    let result = sent
        .map_err(|failure| match failure {
            Failure::Aborted => SummaryFailure::aborted(),
            Failure::Unfinished => {
                SummaryFailure::new("Summary stream ended without a terminal response", false)
            }
            Failure::Overflow => SummaryFailure::new(
                if live {
                    "Live summary exceeded the model context window"
                } else {
                    TOO_LARGE
                },
                !live,
            ),
            Failure::Provider(message) => SummaryFailure::new(
                message
                    .error_message
                    .as_deref()
                    .unwrap_or("Summary request failed"),
                axo_ai::is_fatal_error(&message),
            ),
        })
        .and_then(|message| {
            if message.stop_reason != StopReason::Stop || message.tool_calls().next().is_some() {
                return Err(SummaryFailure::new(NOT_FINISHED, false));
            }
            let text = message.text();
            let too_large = context.must_shrink && estimate_text_tokens(&text) >= replaced_tokens;
            let generated_tokens = if message.usage.output > 0 {
                message.usage.output
            } else {
                estimate_message_tokens(&Message::Assistant(message))
            };
            if text.trim().is_empty() || generated_tokens > output || too_large {
                return Err(SummaryFailure::new(NOT_SMALLER, false));
            }
            Ok(text)
        });
    match result {
        Ok(text) => Ok(GeneratedSummary { text, usage }),
        Err(mut error) => {
            error.usage = usage;
            Err(error)
        }
    }
}

#[allow(
    clippy::result_large_err,
    reason = "Failures retain billable usage inline; boxing adds an unnecessary allocation"
)]
pub(crate) async fn generate(
    context: &SummaryContext<'_>,
    input: &SummaryInput,
    method: SummaryRequest,
    focus: Option<&str>,
    cancel: &CancellationToken,
) -> Result<GeneratedSummary, SummaryFailure> {
    let (history, split_turn) = input.prompts(context.prompts, focus);
    let history = match (history, method, &context.summarizer) {
        (None, ..) => None,
        (Some(_), SummaryRequest::Live, Summarizer::Native(streamer, model)) => {
            let mut messages = lowered(&input.live_prefix);
            messages.extend(input.withheld_systems.iter().cloned().map(Message::System));
            // The live request keeps the agent's own system prompt for the cache, so the
            // rules travel with the instructions.
            messages.push(user(format!(
                "{}\n\n{}",
                context.prompts.rules,
                input.instructions(context.prompts, focus)
            )));
            let transcript = Transcript::new(messages);
            let tokens = input.history_tokens;
            Some(
                request(
                    context,
                    (*streamer, model),
                    transcript,
                    true,
                    tokens,
                    cancel,
                )
                .await?,
            )
        }
        (Some(prompt), ..) => Some(separate(context, prompt, input.history_tokens, cancel).await?),
    };
    let (history, mut usage) = history.map_or((None, Usage::default()), |history| {
        (Some(history.text), history.usage)
    });
    let split_turn = match split_turn {
        Some(prompt) => match separate(context, prompt, input.prefix_tokens, cancel).await {
            Ok(answer) => {
                usage += &answer.usage;
                Some(answer.text)
            }
            Err(mut error) => {
                error.usage += &usage;
                return Err(error);
            }
        },
        None => None,
    };
    let combined = GeneratedSummary {
        text: input.combine(history, split_turn.as_deref()),
        usage,
    };
    if cancel.is_cancelled() {
        let mut error = SummaryFailure::aborted();
        error.usage = combined.usage;
        return Err(error);
    }
    if context.must_shrink && estimate_text_tokens(&combined.text) >= input.replaced_tokens {
        return Err(SummaryFailure {
            usage: combined.usage,
            ..SummaryFailure::new(
                "Combined summary does not shrink the replaced content",
                false,
            )
        });
    }
    Ok(combined)
}

#[allow(
    clippy::result_large_err,
    reason = "Failures retain billable usage inline; boxing adds an unnecessary allocation"
)]
pub(crate) async fn branch(
    context: &SummaryContext<'_>,
    messages: &[AgentMessage],
    replaced_tokens: u64,
    focus: Option<&str>,
    cancel: &CancellationToken,
) -> Result<GeneratedSummary, SummaryFailure> {
    let prompt = separate_prompt(
        &lowered(messages),
        None,
        &with_focus(&context.prompts.branch, focus),
    );
    separate(context, prompt, replaced_tokens, cancel).await
}
