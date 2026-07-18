//! OpenTelemetry tracing setup for TPT Locus (spec.txt §2 Observability).
//!
//! Locus's `tracing` spans (emitted throughout `tpt-locus-core` and `tpt-locus-bus`)
//! are rendered to the console by default and, when [`init_tracing_otel`] is
//! used, exported over OTLP/gRPC to a collector such as Jaeger or Tempo. The
//! same spans are also linked across agent processes via the W3C
//! `traceparent` header carried on NATS messages (see `tpt_locus_bus::trace`).

use anyhow::Result;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::KeyValue;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::trace::TracerProvider as SdkTracerProvider;
use opentelemetry_sdk::Resource;
use tracing_subscriber::prelude::*;

/// Install the default console (fmt) subscriber only. Suitable for local dev
/// without a tracing backend.
pub fn init_tracing_console() {
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer())
        .init();
}

/// Install a console subscriber *and* an OTLP/gRPC exporter targeting
/// `otlp_endpoint` (e.g. `http://localhost:4317`). Spans from every instrumented
/// Locus component are shipped to a standard backend for "thought process"
/// visibility (prompts, tool calls, per-agent latency).
pub fn init_tracing_otel(service_name: &str, otlp_endpoint: &str) -> Result<()> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(otlp_endpoint)
        .build()?;

    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .with_resource(Resource::new(vec![KeyValue::new(
            "service.name",
            service_name.to_string(),
        )]))
        .build();

    let tracer = provider.tracer(service_name.to_string());
    // Make the provider globally available so other crates can grab a tracer.
    opentelemetry::global::set_tracer_provider(provider);

    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer())
        .with(otel_layer)
        .init();
    Ok(())
}
