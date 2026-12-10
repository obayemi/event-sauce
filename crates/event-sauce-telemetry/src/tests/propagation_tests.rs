use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData,
};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;

use super::*;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

struct Pipeline {
    exporter: InMemorySpanExporter,
    _provider: SdkTracerProvider,
    _guard: DefaultGuard,
}

impl Pipeline {
    fn install() -> Self {
        install_propagator();
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(exporter.clone()))
            .build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        Self {
            exporter,
            _provider: provider,
            _guard: guard,
        }
    }

    fn named(&self, name: &str) -> SpanData {
        self.exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .find(|span| span.name == name)
            .unwrap()
    }
}

fn carrier() -> HashMap<String, String> {
    HashMap::from([(
        "traceparent".to_owned(),
        format!("00-{TRACE_ID}-{PARENT_ID}-01"),
    )])
}

#[test]
fn a_span_joins_the_trace_of_its_carrier() {
    let pipeline = Pipeline::install();
    let span = tracing::info_span!("job");
    join(&span, &carrier());
    drop(span);
    let job = pipeline.named("job");
    assert_eq!(job.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(job.parent_span_id.to_string(), PARENT_ID);
}

#[test]
fn an_injected_context_names_the_trace_and_the_span() {
    let pipeline = Pipeline::install();
    let span = tracing::info_span!("enqueue");
    let carried = inject(&span);
    drop(span);
    let enqueue = pipeline.named("enqueue");
    assert_eq!(
        carried["traceparent"],
        format!(
            "00-{}-{}-01",
            enqueue.span_context.trace_id(),
            enqueue.span_context.span_id()
        )
    );
}

#[test]
fn a_context_injected_in_one_span_and_joined_in_another_links_them() {
    let pipeline = Pipeline::install();
    let sender = tracing::info_span!("enqueue");
    let carried = inject(&sender);
    let receiver = tracing::info_span!(parent: None, "run");
    join(&receiver, &carried);
    drop((sender, receiver));
    let (enqueue, run) = (pipeline.named("enqueue"), pipeline.named("run"));
    assert_eq!(run.span_context.trace_id(), enqueue.span_context.trace_id());
    assert_eq!(run.parent_span_id, enqueue.span_context.span_id());
}

#[test]
fn an_empty_carrier_leaves_the_span_a_root() {
    let pipeline = Pipeline::install();
    let span = tracing::info_span!("job");
    join(&span, &HashMap::<String, String>::new());
    drop(span);
    let job = pipeline.named("job");
    assert_ne!(job.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(job.parent_span_id, opentelemetry::trace::SpanId::INVALID);
}

#[test]
fn without_an_opentelemetry_layer_there_is_nothing_to_carry_or_join() {
    install_propagator();
    let span = tracing::info_span!("job");
    assert!(inject(&span).is_empty());
    join(&span, &carrier());
}
