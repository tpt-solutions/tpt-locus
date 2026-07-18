//! Distributed-trace propagation across the messaging bus (spec.txt §2
//! Observability, "Trace propagation across the NATS/gRPC messaging bus").
//!
//! Locus links every agent participating in a single goal into one trace by
//! carrying a W3C [`TraceParent`] (`traceparent`) on each [`BusMessage`]. The
//! orchestrator mints a fresh parent per goal and threads it through task
//! assignments; each agent extracts it, opens a child span, and forwards its
//! own parent on the messages it emits. No tracing backend is required for the
//! linkage itself — the `trace_id` is just a string in the message — but when
//! the `otel` feature is enabled the same context is bridged into OpenTelemetry
//! so spans export to Jaeger/Tempo with correct parentage.

use std::fmt;
use std::str::FromStr;
use tracing::Span;
use uuid::Uuid;

const VERSION: &str = "00";

/// A W3C `traceparent`: `00-<32 hex trace id>-<16 hex span id>-<2 hex flags>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceParent {
    pub trace_id: String,
    pub span_id: String,
    pub flags: u8,
}

impl TraceParent {
    /// Mint a brand-new trace (new trace id + span id).
    pub fn new() -> Self {
        Self {
            trace_id: hex32(),
            span_id: hex16(),
            flags: 1,
        }
    }

    /// Derive a child span that shares this parent's `trace_id` (the canonical
    /// W3C "continue the trace" operation).
    pub fn child(&self) -> Self {
        Self {
            trace_id: self.trace_id.clone(),
            span_id: hex16(),
            flags: self.flags,
        }
    }

    /// The currently active parent, if a trace context is in scope. Without the
    /// `otel` feature this is always `None`; producers should pass an explicit
    /// parent (e.g. one minted per goal) instead.
    pub fn current() -> Option<Self> {
        #[cfg(feature = "otel")]
        {
            use opentelemetry::trace::TraceContextExt;
            let cx = opentelemetry::Context::current();
            let span = cx.span();
            let sc = span.span_context();
            if !sc.is_valid() {
                return None;
            }
            return Some(Self {
                trace_id: sc.trace_id().to_string(),
                span_id: sc.span_id().to_string(),
                flags: sc.trace_flags().to_u8(),
            });
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    }

    /// Open a `tracing` child span linked to `self`, recording the trace linkage
    /// as span fields so both the console and OTLP layers show the connection.
    /// `name` must be a `'static` literal (the `tracing` span name).
    pub fn child_span(&self, name: &'static str) -> Span {
        tracing::span!(
            tracing::Level::INFO,
            "locus_bus_child",
            trace_id = %self.trace_id,
            parent_span_id = %self.span_id,
            span_name = name,
        )
    }
}

impl Default for TraceParent {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{VERSION}-{}-{}-{:02x}",
            self.trace_id, self.span_id, self.flags
        )
    }
}

impl FromStr for TraceParent {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() != 4 || parts[0] != VERSION {
            anyhow::bail!("invalid traceparent: {s}");
        }
        let flags = u8::from_str_radix(parts[3], 16)
            .map_err(|e| anyhow::anyhow!("bad traceparent flags: {e}"))?;
        if !is_hex(parts[1]) || !is_hex(parts[2]) {
            anyhow::bail!("traceparent ids must be hex");
        }
        Ok(Self {
            trace_id: parts[1].to_string(),
            span_id: parts[2].to_string(),
            flags,
        })
    }
}

fn is_hex(s: &str) -> bool {
    s.len().is_multiple_of(2) && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn hex32() -> String {
    let u = Uuid::new_v4();
    let bytes = u.as_bytes();
    let mut s = String::with_capacity(32);
    for b in bytes.iter() {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn hex16() -> String {
    // Take the first 8 bytes (16 hex digits) of a v4 uuid for the span id.
    let u = Uuid::new_v4();
    let bytes = u.as_bytes();
    let mut s = String::with_capacity(16);
    for b in bytes.iter().take(8) {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_w3c_format() {
        let tp = TraceParent::new();
        let s = tp.to_string();
        assert!(s.starts_with("00-"));
        assert_eq!(s.matches('-').count(), 3);
        let back: TraceParent = s.parse().unwrap();
        assert_eq!(back, tp);
        assert_eq!(back.trace_id, tp.trace_id);
        assert_eq!(back.flags, tp.flags);
    }

    #[test]
    fn child_shares_trace_id() {
        let parent = TraceParent::new();
        let child = parent.child();
        assert_eq!(child.trace_id, parent.trace_id);
        assert_ne!(child.span_id, parent.span_id);
    }

    #[test]
    fn rejects_garbage() {
        assert!("nonsense".parse::<TraceParent>().is_err());
        assert!("00-zz-zz-01".parse::<TraceParent>().is_err());
        assert!("00-abc-xyz-01".parse::<TraceParent>().is_err());
    }
}
