//! LLM client abstraction used by [`crate::verify::run_verification_loop`].
//!
//! No real LLM SDK is wired up yet — [`LlmClient`] is the trait boundary a
//! future integration implements. [`ScriptedLlmClient`] is a
//! dependency-free stub for tests and local demos, mirroring the
//! [`crate::persistence::MemoryStore`] pattern.

use std::collections::VecDeque;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Who authored a message in a chat history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatRole {
    System,
    User,
    Assistant,
}

/// A single message in an LLM chat history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: ChatRole,
    pub content: String,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: ChatRole::System,
            content: content.into(),
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: ChatRole::User,
            content: content.into(),
        }
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self {
            role: ChatRole::Assistant,
            content: content.into(),
        }
    }
}

/// Errors from an [`LlmClient`] completion request.
#[derive(Debug, Error)]
pub enum LlmError {
    #[error("llm request failed: {0}")]
    RequestFailed(String),
}

/// Backend that turns a chat history into the next assistant message.
#[async_trait::async_trait]
pub trait LlmClient: Send + Sync {
    async fn complete(&self, history: &[ChatMessage]) -> Result<ChatMessage, LlmError>;
}

/// Dependency-free stub: returns a queue of pre-scripted assistant replies,
/// one per call. Lets tests exercise multi-turn retry flows (bad code, then
/// a fixed candidate) without a real LLM integration.
#[derive(Debug, Default)]
pub struct ScriptedLlmClient {
    responses: Mutex<VecDeque<String>>,
}

impl ScriptedLlmClient {
    /// Build a client that replies with `responses` in order, one per call.
    pub fn new(responses: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().map(Into::into).collect()),
        }
    }
}

#[async_trait::async_trait]
impl LlmClient for ScriptedLlmClient {
    async fn complete(&self, _history: &[ChatMessage]) -> Result<ChatMessage, LlmError> {
        let mut queue = self.responses.lock().unwrap();
        let content = queue
            .pop_front()
            .ok_or_else(|| LlmError::RequestFailed("scripted responses exhausted".into()))?;
        Ok(ChatMessage::assistant(content))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scripted_client_replies_in_order() {
        let client = ScriptedLlmClient::new(["first", "second"]);
        let first = client.complete(&[]).await.unwrap();
        assert_eq!(first.content, "first");
        let second = client.complete(&[]).await.unwrap();
        assert_eq!(second.content, "second");
    }

    #[tokio::test]
    async fn scripted_client_errors_when_exhausted() {
        let client = ScriptedLlmClient::new(Vec::<String>::new());
        assert!(client.complete(&[]).await.is_err());
    }
}
