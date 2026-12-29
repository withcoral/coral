//! The Sub-agent's model, reached through Chat Completions, `OpenAI` Responses,
//! or Anthropic Messages endpoints over Coral's guarded outbound client. A
//! conversation is kept in Coral's own block format and converted here on every
//! call.

mod anthropic;
mod chat_completions;
mod openai_responses;
mod refusal;

use std::time::Duration;

use coral_credentials::Secret;
use coral_outbound::{FetchError, OutboundUrlPolicyError};
use coral_run::RunId;
use refusal::Refusal;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::time::Instant;
use url::Url;

use crate::prompt::{TOOLS, ToolText};
use crate::telemetry::ModelCallTrace;

pub(crate) use coral_agent_model::ModelProtocol as Protocol;

const fn path_suffix(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::ChatCompletions => "chat/completions",
        Protocol::OpenAiResponses => "responses",
        Protocol::Anthropic => "messages",
    }
}

/// A model behind a Chat Completions, `OpenAI` Responses, or Anthropic Messages endpoint.
pub(crate) struct ModelClient {
    http: coral_outbound::Client,
    protocol: Protocol,
    endpoint_url: String,
    model: String,
    api_key: Option<Secret>,
    context_window: Option<u32>,
    /// Merged into every request, where Coral's own fields win.
    request_args: Map<String, Value>,
    retry_waits: [Duration; 3],
}

impl ModelClient {
    /// Reaches `model` under `base_url`, such as `https://host/v1`, speaking `protocol` through `http`.
    #[must_use]
    pub(crate) fn new(
        http: coral_outbound::Client,
        protocol: Protocol,
        base_url: &Url,
        model: String,
        api_key: Option<Secret>,
        context_window: Option<u32>,
        request_args: Map<String, Value>,
    ) -> Self {
        let base = base_url.as_str().trim_end_matches('/');
        Self {
            http,
            protocol,
            endpoint_url: format!("{base}/{}", path_suffix(protocol)),
            model,
            api_key,
            context_window,
            request_args,
            retry_waits: RETRY_WAITS,
        }
    }

    /// The model's context window in tokens.
    pub(crate) fn context_window(&self) -> u32 {
        self.context_window.unwrap_or(CONTEXT_WINDOW_DEFAULT)
    }

    /// Sends `system`, the conversation and the tools the model may call, and returns its reply.
    /// # Errors
    /// Returns why the model gave no reply.
    pub(crate) async fn reply(
        &self,
        system: &str,
        conversation: &[Message],
        tools: &[ToolText],
    ) -> Result<Reply, ModelError> {
        let body = self.encode_request(system, conversation, tools, None)?;
        self.complete(&body).await
    }

    /// Sends `system` and the conversation without tools, for a reply of at most `max_tokens`.
    /// # Errors
    /// Returns why the model gave no reply.
    pub(crate) async fn summarize(
        &self,
        system: &str,
        conversation: &[Message],
        max_tokens: u32,
    ) -> Result<Reply, ModelError> {
        let body = self.encode_request(system, conversation, &[], Some(max_tokens))?;
        self.complete(&body).await
    }

    fn encode_request(
        &self,
        system: &str,
        conversation: &[Message],
        tools: &[ToolText],
        max_tokens: Option<u32>,
    ) -> Result<Vec<u8>, ModelError> {
        let args = &self.request_args;
        let body = match self.protocol {
            Protocol::ChatCompletions => {
                chat_completions::request_body(&self.model, system, conversation, tools, max_tokens)
            }
            Protocol::OpenAiResponses => openai_responses::request_body(
                &self.model,
                system,
                conversation,
                tools,
                max_tokens,
                args,
            ),
            Protocol::Anthropic => {
                anthropic::request_body(&self.model, system, conversation, tools, max_tokens, args)
            }
        };
        let body = body.map_err(|_unwritable| ModelError::Misconfigured)?;
        merged(body, args, max_tokens.is_some())
    }

    fn decode_reply(&self, body: &[u8], latency: Duration) -> Result<Reply, ModelError> {
        match self.protocol {
            Protocol::ChatCompletions => chat_completions::parse_reply(body, &self.model, latency),
            Protocol::OpenAiResponses => openai_responses::parse_reply(body, &self.model, latency),
            Protocol::Anthropic => anthropic::parse_reply(body, &self.model, latency),
        }
    }

    /// Asks for one reply to a fixed prompt, with the Sub-agent's tools, and
    /// does not retry. No Turn asks, so it is no model call in the telemetry.
    /// # Errors
    /// Returns why the model gave no reply.
    pub(crate) async fn probe(&self) -> Result<(), ModelError> {
        let asked = [Message::user("Reply with the word ready.".to_owned())];
        let body = self.encode_request("You are being tested.", &asked, &TOOLS, None)?;
        self.send(&body).await.map(|_reply| ())
    }

    async fn complete(&self, request_body: &[u8]) -> Result<Reply, ModelError> {
        let mut call = ModelCallTrace::open(&self.model, &self.endpoint_url);
        let mut result = self.send(request_body).await;
        for wait in self.retry_waits {
            if !matches!(result, Err(ModelError::Unavailable(_))) {
                break;
            }
            tokio::time::sleep(wait).await;
            call.retried();
            result = self.send(request_body).await;
        }
        call.ended(&result);
        result
    }

    async fn send(&self, request_body: &[u8]) -> Result<Reply, ModelError> {
        let sent_at = Instant::now();
        let mut builder = self
            .http
            .post(&self.endpoint_url)
            .map_err(|_rejected| ModelError::Forbidden)?
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(request_body.to_vec());
        match self.protocol {
            Protocol::ChatCompletions | Protocol::OpenAiResponses => {
                if let Some(key) = &self.api_key {
                    builder = builder.bearer_auth(key.expose());
                }
            }
            Protocol::Anthropic => {
                builder = builder.header("anthropic-version", anthropic::VERSION);
                if let Some(key) = &self.api_key {
                    builder = builder.header("x-api-key", key.expose());
                }
            }
        }
        let response = builder
            .send()
            .await
            .map_err(|error| match FetchError::from(error) {
                FetchError::DestinationRejected => ModelError::Forbidden,
                FetchError::Http(_) => ModelError::Unavailable(None),
            })?;
        match response.status() {
            status if status.is_success() => {}
            status if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() => {
                return Err(ModelError::Unavailable(Some(status)));
            }
            status => {
                // A 413 is too long whatever its body. With another status, a body that
                // is missing or oversized reads as any other refusal.
                let body = coral_outbound::read_bounded_body(response, REFUSAL_BODY_LIMIT).await;
                return Err(match Refusal::read(status, &body.unwrap_or_default()) {
                    Refusal::ContextTooLong => ModelError::ContextTooLong(status),
                    Refusal::Other => ModelError::Refused(status),
                });
            }
        }
        let body = coral_outbound::read_bounded_body(response, BODY_LIMIT)
            .await
            .map_err(|error| match error {
                OutboundUrlPolicyError::BodyTooLarge { .. } => ModelError::Misconfigured,
                _ => ModelError::Unavailable(None),
            })?;
        let latency = sent_at.elapsed();
        self.decode_reply(&body, latency)
    }
}

/// The names of the fields that cap a reply's tokens, one for each protocol.
const TOKEN_CAPS: [&str; 3] = ["max_completion_tokens", "max_output_tokens", "max_tokens"];

/// The bytes of `body` with `args` merged in. A field that Coral wrote wins,
/// and so does its cap on the tokens of a summary.
fn merged(body: Value, args: &Map<String, Value>, capped: bool) -> Result<Vec<u8>, ModelError> {
    let Value::Object(mut body) = body else {
        return Err(ModelError::Misconfigured);
    };
    for (name, value) in args {
        let capped = capped && TOKEN_CAPS.contains(&name.as_str());
        if !capped && !body.contains_key(name) {
            body.insert(name.clone(), value.clone());
        }
    }
    serde_json::to_vec(&body).map_err(|_unwritable| ModelError::Misconfigured)
}

/// Parses a tool's static JSON schema string into a [`Value`].
fn tool_parameters(tool: &ToolText) -> Value {
    serde_json::from_str(tool.parameters)
        .expect("a tool's parameters are JSON, as the prompt's tests check")
}

/// A function tool declaration shared by OpenAI-family endpoints.
#[derive(Serialize)]
struct FunctionTool<'a> {
    name: &'a str,
    description: &'a str,
    parameters: Value,
    strict: bool,
}

impl<'a> From<&'a ToolText> for FunctionTool<'a> {
    fn from(tool: &'a ToolText) -> Self {
        Self {
            name: tool.name,
            description: tool.description,
            parameters: tool_parameters(tool),
            strict: false,
        }
    }
}

/// Whether a stored reasoning block written by `writer` under `stored_protocol`
/// may be replayed to `expected_model` over `expected_protocol`. Legacy rows
/// with no recorded protocol belong to Chat Completions.
fn reasoning_matches(
    writer: &str,
    stored_protocol: Option<Protocol>,
    expected_protocol: Protocol,
    expected_model: &str,
) -> bool {
    writer == expected_model
        && stored_protocol.unwrap_or(Protocol::ChatCompletions) == expected_protocol
}

/// One message of a conversation, in Coral's own block format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Message {
    pub(crate) role: Role,
    pub(crate) content: Vec<Block>,
}

impl Message {
    /// What the lead wrote.
    pub(crate) fn user(text: String) -> Self {
        Self {
            role: Role::User,
            content: vec![Block::Text { text }],
        }
    }

    /// The results of the model's tool calls, in the order it made them.
    pub(crate) fn tool_results(results: Vec<Block>) -> Self {
        Self {
            role: Role::User,
            content: results,
        }
    }

    /// The text of the message, without its tool calls.
    pub(crate) fn text(&self) -> String {
        let texts = self.content.iter().filter_map(|block| match block {
            Block::Text { text } => Some(text.as_str()),
            Block::Reasoning { .. }
            | Block::ToolUse(_)
            | Block::ToolResult { .. }
            | Block::Summary { .. } => None,
        });
        texts.collect()
    }

    /// The tool calls the model made in this message.
    pub(crate) fn tool_calls(&self) -> impl Iterator<Item = &ToolCall> {
        self.content.iter().filter_map(|block| match block {
            Block::ToolUse(call) => Some(call),
            Block::Text { .. }
            | Block::Reasoning { .. }
            | Block::ToolResult { .. }
            | Block::Summary { .. } => None,
        })
    }
}

/// Who wrote a message: the lead or a tool's result is the user.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    User,
    Assistant,
}

/// One part of a message. It is stored as JSON under these names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Block {
    Text {
        text: String,
    },
    /// What the model reasoned before it replied, and the configured `model`
    /// (and `protocol`) that wrote it.
    Reasoning {
        text: String,
        model: String,
        /// The protocol that wrote this block; absent in older Chat Completions rows.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "optional_protocol"
        )]
        protocol: Option<Protocol>,
        /// Opaque protocol payload needed to replay this reasoning verbatim
        /// (e.g. `OpenAI` Responses `encrypted_content`, Anthropic thinking
        /// signature or `redacted_thinking` data).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        opaque: Option<Value>,
    },
    ToolUse(ToolCall),
    ToolResult {
        tool_use_id: String,
        content: String,
        /// Whether the tool call returned an error rather than a normal result.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_error: bool,
        /// The Run that an `exec` started.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
    },
    /// The model's summary of the thread's older messages, which later calls read in their place.
    Summary {
        text: String,
        /// The position of the first message that the summary leaves whole.
        kept_from: usize,
    },
}

/// A tool call that the model made.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ToolCall {
    pub(crate) id: String,
    pub(crate) name: String,
    /// The arguments as the model wrote them, which may not be JSON.
    pub(crate) arguments: String,
}

impl ToolCall {
    /// The block that answers this call with `content`, whether it errored, and the Run it started.
    pub(crate) fn result(&self, content: String, is_error: bool, run_id: Option<RunId>) -> Block {
        Block::ToolResult {
            tool_use_id: self.id.clone(),
            content,
            is_error,
            run_id: run_id.map(|run_id| run_id.as_str().to_owned()),
        }
    }
}

/// The model's reply, and the record of the call that produced it.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) message: Message,
    pub(crate) call: ModelCall,
    /// Why the model stopped, as the server wrote it (or normalized for telemetry).
    pub(crate) finish_reason: Option<String>,
}

/// The record of one model call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModelCall {
    /// The model that answered, as the server named it.
    pub(crate) model: String,
    pub(crate) latency: Duration,
    /// `None` when the server reported no usage.
    pub(crate) usage: Option<Usage>,
}

/// The tokens one model call used. Cached input is counted apart from `input_tokens`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::struct_field_names,
    reason = "the names Coral's usage record keeps"
)]
pub(crate) struct Usage {
    pub(crate) input_tokens: i64,
    pub(crate) cache_read_input_tokens: i64,
    pub(crate) output_tokens: i64,
}

impl Usage {
    /// Total tokens reported for one model call, or `None` when zero.
    pub(crate) fn context_tokens(self) -> Option<usize> {
        let total = self
            .input_tokens
            .max(0)
            .saturating_add(self.cache_read_input_tokens.max(0))
            .saturating_add(self.output_tokens.max(0));
        usize::try_from(total).ok().filter(|&tokens| tokens > 0)
    }
}

/// Why the model gave no reply. The text never holds the server's answer, the key or the conversation.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ModelError {
    /// The server could not be reached (`None`), or stayed busy or failing with this status,
    /// through every retry.
    #[error("the model server is unavailable")]
    Unavailable(Option<StatusCode>),
    /// The server refused the request.
    #[error("the model server refused the request with status {0}")]
    Refused(StatusCode),
    /// The server refused the request because it does not fit the model's context window.
    #[error("the conversation is too long for the model: start a new agent with a narrower brief")]
    ContextTooLong(StatusCode),
    /// The destination policy forbids the server.
    #[error("the model settings do not lead to a model endpoint Coral may use")]
    Forbidden,
    /// The request could not be written, or the server's answer could not be read, for the
    /// configured protocol.
    #[error("the model server's answer does not read as a reply of its protocol")]
    Misconfigured,
}

/// The waits before each retry of a send that failed or an answer of 429 or 5xx.
const RETRY_WAITS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// The context window of a model that nobody gave one. A larger model is
/// compacted earlier than it needs; a smaller one needs its own.
const CONTEXT_WINDOW_DEFAULT: u32 = 128_000;

/// The largest answer Coral reads from the model server.
const BODY_LIMIT: usize = 4 << 20;

/// The most of a refusal that Coral reads to learn whether the request was too long.
const REFUSAL_BODY_LIMIT: usize = 64 << 10;

/// Serde codec for `Option<Protocol>`, matching the stored JSON strings
/// (`"chat_completions"`, `"openai_responses"`, `"anthropic"`).
mod optional_protocol {
    use serde::{Deserialize, Deserializer, Serializer, de};

    use super::Protocol;

    const VARIANTS: &[&str] = &["chat_completions", "openai_responses", "anthropic"];

    #[expect(
        clippy::ref_option,
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's `with` signature passes `&Option<T>`"
    )]
    pub(super) fn serialize<S>(
        protocol: &Option<Protocol>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match protocol {
            Some(protocol) => serializer.serialize_str(match protocol {
                Protocol::ChatCompletions => "chat_completions",
                Protocol::OpenAiResponses => "openai_responses",
                Protocol::Anthropic => "anthropic",
            }),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Option<Protocol>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let Some(name) = Option::<String>::deserialize(deserializer)? else {
            return Ok(None);
        };
        match name.as_str() {
            "chat_completions" => Ok(Some(Protocol::ChatCompletions)),
            "openai_responses" => Ok(Some(Protocol::OpenAiResponses)),
            "anthropic" => Ok(Some(Protocol::Anthropic)),
            other => Err(de::Error::unknown_variant(other, VARIANTS)),
        }
    }
}

#[cfg(test)]
mod tests;
