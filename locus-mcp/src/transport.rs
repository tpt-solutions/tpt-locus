//! Bidirectional transports for the MCP protocol.
//!
//! An [`Transport`] is a frame-agnostic, line-delimited JSON carrier: each
//! message is a complete JSON-RPC object on its own line. Two implementations
//! are provided:
//!
//! * [`channel`] — an in-process loopback pair used for tests and for running
//!   a client and server in the same binary (e.g. the CLI driving the bundled
//!   tool registry as an MCP server).
//! * [`StdioTransport`] — talks to a child process over its stdin/stdout,
//!   the canonical way MCP clients launch external tool servers.

use anyhow::Result;
use async_trait::async_trait;
use futures::channel::mpsc;
use futures::StreamExt;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, trace};

/// A bidirectional line-delimited JSON transport.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Send a single JSON-RPC message (one line).
    async fn send(&self, message: &str) -> Result<()>;

    /// Receive the next JSON-RPC message, or `None` when the transport is
    /// closed (e.g. the peer process exited).
    async fn receive(&self) -> Result<Option<String>>;
}

/// One end of an in-process loopback pair. What is sent on one end is received
/// on the other.
struct ChannelEnd {
    tx: mpsc::UnboundedSender<String>,
    rx: Arc<Mutex<mpsc::UnboundedReceiver<String>>>,
    closed: bool,
}

impl ChannelEnd {
    fn new(
        tx: mpsc::UnboundedSender<String>,
        rx: mpsc::UnboundedReceiver<String>,
    ) -> Self {
        Self {
            tx,
            rx: Arc::new(Mutex::new(rx)),
            closed: false,
        }
    }
}

#[async_trait]
impl Transport for ChannelEnd {
    async fn send(&self, message: &str) -> Result<()> {
        if self.closed {
            anyhow::bail!("transport closed");
        }
        trace!(len = message.len(), "mcp send");
        self.tx
            .unbounded_send(message.to_string())
            .map_err(|e| anyhow::anyhow!("loopback send failed: {e}"))?;
        Ok(())
    }

    async fn receive(&self) -> Result<Option<String>> {
        let mut rx = self.rx.lock().await;
        match rx.next().await {
            Some(msg) => {
                trace!(len = msg.len(), "mcp recv");
                Ok(Some(msg))
            }
            None => Ok(None),
        }
    }
}

/// Create a connected pair of [`Transport`]s. Messages sent on the first are
/// received on the second and vice versa. Dropping both ends closes the pipe.
pub fn channel() -> (Box<dyn Transport>, Box<dyn Transport>) {
    let (a_tx, b_rx) = mpsc::unbounded::<String>();
    let (b_tx, a_rx) = mpsc::unbounded::<String>();
    let a = Box::new(ChannelEnd::new(a_tx, a_rx));
    let b = Box::new(ChannelEnd::new(b_tx, b_rx));
    (a, b)
}

/// A transport layered over a process's stdin/stdout, used by MCP clients to
/// drive an external server binary (or by a server binary launched by a host).
pub struct StdioTransport {
    child: tokio::process::Child,
    writer: Arc<Mutex<tokio::io::BufWriter<tokio::process::ChildStdin>>>,
    reader: Arc<Mutex<tokio::io::BufReader<tokio::process::ChildStdout>>>,
}

impl StdioTransport {
    /// Spawn `command` (with optional `args`) and attach the transport to its
    /// stdin/stdout. The child is killed when this value is dropped.
    pub fn spawn(command: &str, args: &[&str]) -> Result<Self> {
        let mut cmd = tokio::process::Command::new(command);
        cmd.args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit());
        let mut child = cmd.spawn().map_err(|e| {
            anyhow::anyhow!("failed to spawn MCP server '{command}': {e}")
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow::anyhow!("child had no stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("child had no stdout"))?;
        Ok(Self {
            child,
            writer: Arc::new(Mutex::new(tokio::io::BufWriter::new(stdin))),
            reader: Arc::new(Mutex::new(tokio::io::BufReader::new(stdout))),
        })
    }
}

#[async_trait]
impl Transport for StdioTransport {
    async fn send(&self, message: &str) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let mut w = self.writer.lock().await;
        w.write_all(message.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        debug!(len = message.len(), "mcp stdio send");
        Ok(())
    }

    async fn receive(&self) -> Result<Option<String>> {
        use tokio::io::AsyncBufReadExt;
        let mut r = self.reader.lock().await;
        let mut line = String::new();
        match r.read_line(&mut line).await? {
            0 => Ok(None),
            _ => {
                let line = line.trim_end().to_string();
                debug!(len = line.len(), "mcp stdio recv");
                Ok(Some(line))
            }
        }
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// A transport for the *server* side of a stdio MCP session: it reads from the
/// process's own stdin and writes to its stdout, so a host can launch Locus as
/// an MCP server (e.g. `locus mcp serve`).
pub struct StdioServerTransport {
    writer: Arc<Mutex<tokio::io::BufWriter<tokio::io::Stdout>>>,
    reader: Arc<Mutex<tokio::io::BufReader<tokio::io::Stdin>>>,
}

impl StdioServerTransport {
    pub fn new() -> Self {
        Self {
            writer: Arc::new(Mutex::new(tokio::io::BufWriter::new(tokio::io::stdout()))),
            reader: Arc::new(Mutex::new(tokio::io::BufReader::new(tokio::io::stdin()))),
        }
    }
}

impl Default for StdioServerTransport {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Transport for StdioServerTransport {
    async fn send(&self, message: &str) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let mut w = self.writer.lock().await;
        w.write_all(message.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        debug!(len = message.len(), "mcp stdio server send");
        Ok(())
    }

    async fn receive(&self) -> Result<Option<String>> {
        use tokio::io::AsyncBufReadExt;
        let mut r = self.reader.lock().await;
        let mut line = String::new();
        match r.read_line(&mut line).await? {
            0 => Ok(None),
            _ => Ok(Some(line.trim_end().to_string())),
        }
    }
}
