//! Run scripts against the agent's nested-call pipeline and the session's job registry.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, SeekFrom, Write};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo_agent::{
    Calls, ExecutionMode, Replay, Tool, ToolContext, ToolError, ToolOutput, ToolUpdate,
};
use axo_ai::{JsonMap, ToolCall, UserBlock};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{SessionHooks, journal};
use crate::config::CodemodeSettings;
use crate::error::Error;
use crate::jobs::command::OutputState;
use crate::jobs::task::{ForegroundUpdates, TaskEnd, TaskProgress, TaskRequest, TaskScope};
use crate::script::{self, ScriptHost};
use crate::store::Entry;
use crate::tools::{SessionTools, deferred, file_records_in, truncate};

const PROGRESS_BYTES: usize = 20 * 1024;
const UPDATE_THROTTLE: Duration = Duration::from_millis(100);

const GUIDELINES: &[Cow<'static, str>] = &[
    Cow::Borrowed(
        "Prefer codemode when a step takes several tool calls whose raw results you don't need to read one by one: loops over files or items, edits across several files, independent calls run together with Promise.all, or large results you filter, count or summarize before printing. One script costs one turn and returns only what you print or return.",
    ),
    Cow::Borrowed(
        "Call tools directly for a single call, or when each result decides your next step.",
    ),
];

const DESCRIPTION: &str = "Run a JavaScript script that calls your tools and returns only what it prints or returns.

The script is the body of an async function in plain JavaScript: no TypeScript, imports, require, fetch, timers, Intl or filesystem access. Call any tool as `await tools.<name>(args)` with the arguments of a direct call. A tool with a typed result returns an object (shapes below); any other tool returns its text. A call rejects when the tool is blocked or fails without a result. A failing command still resolves: check `exitCode`.

- `print(...values)` or `return value` produces the output; objects print as JSON. Output over the budget is cut in the middle and saved to an `out://` file.
- `store(key, value)` and `load(key)` keep small JSON values for later scripts in this conversation; they are saved only if the script succeeds. Keep large data in files under local://.
- `await searchTools(query)` lists tools by name or description; `await describeTool(name)` returns a tool's argument and result schemas. Both are async.
- Each script starts fresh: no variables survive. Calls that completed are not undone when a script fails.
- A script still running after a while continues in the background as bg_N, like a long command. Inside a script, a command runs in the background only with `async: true`.

Result shapes:
- bash → { output, exitCode, exit, truncated, fullOutput, job, durationMs }
- read → { files: [{ path, kind, text, totalLines, lines, truncated, nextOffset, entries, bytes, error }] }
- grep → { matches: [{ path, line, text, context }], files, counts, truncated }
- find → { paths, truncated }
- wait → { reason, results: [{ job, message, label, text, isError, value }], running }
- spawn → { job } or { team, jobs }";

pub(super) struct CodemodeTool {
    hooks: OnceLock<Weak<SessionHooks>>,
    tools: Arc<SessionTools>,
    settings: CodemodeSettings,
    pool: script::Pool,
}

impl CodemodeTool {
    pub(super) fn new(
        tools: Arc<SessionTools>,
        settings: CodemodeSettings,
        pool: script::Pool,
    ) -> Self {
        Self {
            hooks: OnceLock::new(),
            tools,
            settings,
            pool,
        }
    }

    pub(super) fn attach(&self, hooks: Weak<SessionHooks>) {
        let _ = self.hooks.set(hooks);
    }
}

#[derive(Deserialize)]
struct Arguments {
    code: String,
    timeout: Option<f64>,
    #[serde(default, rename = "async")]
    run_async: bool,
}

#[async_trait]
impl Tool for CodemodeTool {
    fn name(&self) -> &str {
        "codemode"
    }

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn prompt_guidelines(&self) -> &[Cow<'static, str>] {
        GUIDELINES
    }

    fn parameters(&self) -> &Value {
        static PARAMETERS: LazyLock<Value> = LazyLock::new(|| {
            json!({
                "type": "object", "required": ["code"], "additionalProperties": false,
                "properties": {
                    "code": { "type": "string", "description": "JavaScript: the body of an async function." },
                    "timeout": { "type": "number", "description": "Seconds before the script is stopped. No default." },
                    "async": { "type": "boolean", "description": "Run in the background at once and return its job id." }
                }
            })
        });
        &PARAMETERS
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Never
    }

    fn nestable(&self) -> bool {
        false
    }

    fn raw_input(&self) -> Option<&str> {
        Some("code")
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let Arguments {
            code,
            timeout,
            run_async,
        } = serde_json::from_value(Value::Object(cx.call.arguments.clone()))
            .map_err(|error| ToolError(error.to_string()))?;
        let hooks = self
            .hooks
            .get()
            .and_then(Weak::upgrade)
            .filter(|_| cx.calls.available())
            .ok_or_else(|| ToolError("codemode needs an agent session".into()))?;
        let timeout = timeout
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|error| ToolError(format!("Invalid script timeout: {error}")))?;
        let store = hooks.journal.read(journal::View::script_store);
        let label = code
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or("")
            .chars()
            .take(80)
            .collect();
        let request = TaskRequest {
            label,
            run_async,
            promote_after: Duration::from_millis(self.settings.promote_after_ms),
            timeout,
        };
        let setup = Setup {
            limits: script::Limits {
                memory_bytes: (self.settings.memory_mb as usize).saturating_mul(1 << 20),
                cpu: Duration::from_millis(self.settings.cpu_ms),
                max_calls: self.settings.max_calls,
                max_in_flight: self.settings.max_in_flight as usize,
                ..script::Limits::default()
            },
            pool: self.pool.clone(),
            max_output_bytes: (self.settings.max_output_tokens as usize).saturating_mul(4),
            root_call: cx.call.id.clone(),
        };
        let calls = cx.calls.clone();
        self.tools
            .runner
            .run_task(&cx, request, move |scope| {
                run_script(code, store, calls, scope, Arc::downgrade(&hooks), setup)
            })
            .await
    }
}

/// Commits a script's store changes over the branch's current store, which other
/// scripts may have changed since this one started. Fails if the merged store would
/// grow past `max_total`; a store already over it may still shrink.
async fn commit_store(
    hooks: &SessionHooks,
    changes: script::StoreChanges,
    max_total: usize,
) -> Result<(), String> {
    loop {
        let (revision, current) = hooks
            .journal
            .read(|view| (view.revision, view.script_store()));
        let before = script::store_bytes(&current);
        let mut merged: BTreeMap<_, _> = current.iter().collect();
        for key in &changes.delete {
            merged.remove(key);
        }
        merged.extend(&changes.set);
        let after = script::store_bytes(merged);
        if after > max_total && after > before {
            return Err("store total limit exceeded".into());
        }
        let entry = Entry::ScriptStore {
            base: journal::base(),
            set: changes.set.clone(),
            delete: changes.delete.clone(),
        };
        // Commits only over the store just checked; another commit in between retries.
        match hooks.append_if(revision, vec![entry]).await {
            Err(Error::ContextChanged) => continue,
            result => return result.map(|_| ()).map_err(|error| error.to_string()),
        }
    }
}

#[derive(Default)]
struct Counts {
    by_name: BTreeMap<String, u32>,
    failed: u32,
}

#[derive(Default)]
struct Stream {
    last_sent: Option<Instant>,
    dirty: bool,
}

struct Driver {
    calls: Calls,
    log: File,
    log_error: Mutex<Option<io::Error>>,
    progress: Arc<Mutex<TaskProgress>>,
    counts: Mutex<Counts>,
    output_state: Arc<OutputState>,
    updates: ForegroundUpdates,
    stream: Mutex<Stream>,
}

impl Driver {
    fn flush(&self, force: bool) {
        let progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        let mut stream = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
        let due = stream.dirty
            && (force
                || stream
                    .last_sent
                    .is_none_or(|last| last.elapsed() >= UPDATE_THROTTLE));
        if !due {
            return;
        }
        stream.dirty = false;
        stream.last_sent = Some(Instant::now());
        let snapshot = progress
            .text
            .strip_suffix('\n')
            .unwrap_or(&progress.text)
            .to_owned();
        drop(stream);
        drop(progress);
        self.updates.send(ToolUpdate {
            content: vec![UserBlock::Text { text: snapshot }],
            details: None,
        });
    }
}

#[async_trait]
impl ScriptHost for Driver {
    async fn call(&self, tool: &str, arguments: JsonMap) -> Result<Value, String> {
        let output = self.calls.call(tool, arguments).await;
        self.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .files
            .extend(file_records_in(output.details.as_ref()));
        {
            let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
            *counts.by_name.entry(tool.to_owned()).or_default() += 1;
            counts.failed += u32::from(output.is_error);
        }
        if let Some(value) = output.structured_content {
            return Ok(value);
        }
        let text = output
            .content
            .iter()
            .map(|block| match block {
                UserBlock::Text { text } => text.as_str(),
                UserBlock::Image { .. } => "[image]",
            })
            .collect::<Vec<_>>()
            .join("\n");
        if output.is_error {
            Err(text)
        } else {
            Ok(Value::String(text))
        }
    }

    fn search(&self, query: &str) -> Value {
        // ponytail: discovery lists mode-denied tools; the policy still gates each call.
        let query = query.to_lowercase();
        let (names, rest): (Vec<_>, Vec<_>) = self
            .calls
            .tools()
            .into_iter()
            .partition(|tool| tool.name().to_lowercase().contains(&query));
        json!(
            names
                .into_iter()
                .chain(
                    rest.into_iter()
                        .filter(|tool| { tool.description().to_lowercase().contains(&query) })
                )
                .take(50)
                .map(|tool| json!({
                    "name": tool.name(), "summary": deferred::summary(&*tool)
                }))
                .collect::<Vec<_>>()
        )
    }

    fn describe(&self, name: &str) -> Result<Value, String> {
        let tool = self
            .calls
            .tools()
            .into_iter()
            .find(|tool| tool.name() == name)
            .ok_or_else(|| format!("Tool {name} not found"))?;
        Ok(json!({
            "name": tool.name(), "description": tool.description(),
            "parameters": tool.parameters(), "output": tool.output_schema(),
        }))
    }

    fn output(&self, text: &str) {
        // Runs on the VM thread, not an async worker. File writes are unbuffered.
        match writeln!(&self.log, "{text}") {
            Ok(()) => self.output_state.appended((text.len() + 1) as u64),
            Err(error) => {
                self.log_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get_or_insert(error);
                self.output_state.capture_failed();
            }
        }
        {
            let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
            progress.text.push_str(text);
            progress.text.push('\n');
            let mut start = progress.text.len().saturating_sub(PROGRESS_BYTES);
            while !progress.text.is_char_boundary(start) {
                start += 1;
            }
            progress.text.drain(..start);
            self.stream
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .dirty = true;
        }
        self.flush(false);
    }

    fn abandon(&self) {
        self.calls.cancel();
    }
}

/// How one script runs, fixed when its call starts.
struct Setup {
    limits: script::Limits,
    pool: script::Pool,
    max_output_bytes: usize,
    /// The model's `codemode` call, which every nested call runs under.
    root_call: String,
}

async fn run_script(
    code: String,
    store: BTreeMap<String, Value>,
    calls: Calls,
    scope: TaskScope,
    hooks: Weak<SessionHooks>,
    setup: Setup,
) -> TaskEnd {
    let Setup {
        limits,
        pool,
        max_output_bytes,
        root_call,
    } = setup;
    let max_store = limits.store_total_bytes;
    let driver = Arc::new(Driver {
        calls,
        log: scope.log.into_std().await,
        log_error: Mutex::default(),
        progress: scope.progress,
        counts: Mutex::default(),
        output_state: scope.output_state,
        updates: scope.updates,
        stream: Mutex::default(),
    });
    let end = {
        let run = script::run(
            &code,
            store,
            driver.clone(),
            limits,
            &pool,
            scope.cancel.clone(),
        );
        tokio::pin!(run);
        let mut tick = tokio::time::interval(UPDATE_THROTTLE);
        loop {
            tokio::select! {
                biased;
                end = &mut run => break end,
                _ = tick.tick() => driver.flush(false),
            }
        }
    };
    // Every nested call has returned; any still pending will never end.
    if let Some(hooks) = hooks.upgrade() {
        hooks.forget_nested(&root_call);
    }
    let output_url = format!("out://{}", scope.output);
    let log_error = driver
        .log_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    let mut log = String::new();
    let read = async {
        let mut file = tokio::fs::File::from_std(driver.log.try_clone()?);
        file.seek(SeekFrom::Start(0)).await?;
        file.read_to_string(&mut log).await
    }
    .await;
    let error_line = end.error.as_ref().and_then(|error| error.line);
    let mut error = end.error.map(|error| match error.line {
        Some(line) => format!("{} (line {line})", error.message),
        None => error.message,
    });
    let (mut text, cut) = shape_output(
        log.strip_suffix('\n').unwrap_or(&log),
        max_output_bytes,
        &output_url,
    );
    let log_error = log_error.or_else(|| read.err());
    let io_failed = log_error.is_some();
    let mut details = JsonMap::new();
    let mut failure = String::new();
    let append_failure = |text: &mut String, failure: &mut String, part: &str| {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str(part);
        if !failure.is_empty() {
            failure.push_str("\n\n");
        }
        failure.push_str(part);
    };
    if cut || io_failed {
        details.insert("fullOutput".into(), json!(output_url));
    }
    if let Some(error) = log_error {
        tracing::warn!(job = %scope.job, %error, "Script log I/O failed");
        append_failure(
            &mut text,
            &mut failure,
            &format!(
                "Script output could not be fully recorded or read: {error}. Output log: {output_url}"
            ),
        );
    } else if error.is_none()
        && !scope.cancel.is_cancelled()
        && (!end.store.set.is_empty() || !end.store.delete.is_empty())
    {
        let saved = match hooks.upgrade() {
            Some(hooks) => commit_store(&hooks, end.store, max_store).await,
            None => Err("session closed".into()),
        };
        if let Err(save_error) = saved {
            error = Some(format!(
                "Script succeeded but its stored values could not be saved: {save_error}"
            ));
        }
    }
    let counts = driver.counts.lock().unwrap_or_else(PoisonError::into_inner);
    let is_error = error.is_some() || io_failed;
    if let Some(error) = error {
        let mut part = format!("Script failed: {error}");
        if !counts.by_name.is_empty() {
            let completed = counts
                .by_name
                .iter()
                .map(|(name, count)| format!("{name} ×{count}"))
                .collect::<Vec<_>>()
                .join(", ");
            part.push_str(&format!(
                "\nCompleted before the failure: {completed}. Their effects were not undone."
            ));
        }
        append_failure(&mut text, &mut failure, &part);
    } else if text.is_empty() {
        text = "(no output)".into();
    }
    if !failure.is_empty() {
        details.insert("failure".into(), json!(failure));
    }
    details.insert("calls".into(), json!(end.calls));
    details.insert("failedCalls".into(), json!(counts.failed));
    details.insert("peakInFlight".into(), json!(end.peak_in_flight));
    details.insert("toolCounts".into(), json!(counts.by_name));
    if let Some(line) = error_line {
        details.insert("errorLine".into(), json!(line));
    }
    details.insert(
        "cpuMs".into(),
        json!(end.cpu.as_millis().min(u64::MAX.into()) as u64),
    );
    TaskEnd {
        text,
        is_error,
        details,
    }
}

fn shape_output(body: &str, max_bytes: usize, output_url: &str) -> (String, bool) {
    if body.len() <= max_bytes {
        return (body.into(), false);
    }
    let head_bytes = max_bytes * 2 / 5;
    let head = truncate::truncate_head(
        body,
        truncate::Limits {
            max_lines: usize::MAX,
            max_bytes: head_bytes,
        },
    )
    .content;
    let tail_start = body.len() - (max_bytes - head_bytes);
    let tail = if tail_start > 0 && body.as_bytes()[tail_start - 1] == b'\n' {
        &body[tail_start..]
    } else {
        let start = truncate::floor_char_boundary(body, tail_start);
        body[start..].split_once('\n').map_or("", |(_, tail)| tail)
    };
    let omitted = body.len() - head.len() - tail.len();
    (
        format!("{head}\n[… {omitted} bytes omitted; full output: {output_url} …]\n{tail}"),
        true,
    )
}

#[cfg(test)]
#[tokio::test]
async fn result_shapes_match_tool_schemas() {
    fn has_property(schema: &Value, key: &str) -> bool {
        match schema {
            Value::Object(fields) => {
                fields
                    .get("properties")
                    .is_some_and(|props| props.get(key).is_some())
                    || fields.values().any(|schema| has_property(schema, key))
            }
            Value::Array(schemas) => schemas.iter().any(|schema| has_property(schema, key)),
            _ => false,
        }
    }

    let (_dir, session) = super::program_results::session(vec![]).await;
    let tools = session.hooks.declared_tools();
    let shapes = DESCRIPTION.split_once("Result shapes:\n").unwrap().1;
    for line in shapes.lines() {
        let (name, shape) = line.strip_prefix("- ").unwrap().split_once(" → ").unwrap();
        let tool = tools.iter().find(|tool| tool.name() == name).unwrap();
        let schema = tool.output_schema().unwrap();
        for key in shape
            .split(|ch: char| !ch.is_ascii_alphanumeric())
            .filter(|key| !key.is_empty() && *key != "or")
        {
            assert!(
                has_property(schema, key),
                "{name} advertises {key}, but it is missing from {schema}"
            );
        }
    }
}
