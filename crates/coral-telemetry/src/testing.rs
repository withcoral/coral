//! Span capture for tests that assert what Coral traces.

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::logs::{
    InMemoryLogExporter, LogExporter, LoggerProviderBuilder, SdkLoggerProvider, SimpleLogProcessor,
};
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData,
};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;

use crate::{OtlpLogFilter, OtlpSpanFilter, PastSpanLayer};

/// Records every finished span in memory.
///
/// In a test binary with other tests, install [`SpanCapture::subscriber`]
/// once for the process with `set_global_default` and select the test's own
/// spans, by trace or attribute: a subscriber set for one thread with
/// `set_default` misses a callsite another test's thread registered first.
/// Add [`SpanCapture::layer`] to a subscriber that needs other layers too.
#[derive(Debug, Clone)]
pub struct SpanCapture {
    provider: SdkTracerProvider,
    exporter: InMemorySpanExporter,
}

impl Default for SpanCapture {
    fn default() -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        Self { provider, exporter }
    }
}

impl SpanCapture {
    /// A capture whose spans also go to `other`, such as an exporter that
    /// fails, so tests can show what export does not change.
    #[must_use]
    pub fn beside<E>(other: E) -> Self
    where
        E: opentelemetry_sdk::trace::SpanExporter + 'static,
    {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .with_simple_exporter(other)
            .build();
        Self { provider, exporter }
    }

    /// A capture whose spans also go through the span export filter, into
    /// `export`.
    #[must_use]
    pub fn exporting_to(export: &ExportCapture) -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .with_span_processor(OtlpSpanFilter::new(
                SimpleSpanProcessor::new(export.spans.clone()),
                Targets::new().with_default(LevelFilter::TRACE),
            ))
            .build();
        Self { provider, exporter }
    }

    /// A subscriber that gives every span trace context and captures it.
    #[must_use]
    pub fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
        tracing_subscriber::Registry::default().with(self.layer())
    }

    /// A layer that gives every span it sees trace context and captures it,
    /// with the spans [`crate::RunTrace::record_past`] records.
    #[must_use]
    pub fn layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: tracing::Subscriber + for<'span> LookupSpan<'span>,
    {
        let tracer = self.provider.tracer("coral-test");
        tracing_opentelemetry::layer()
            .with_tracer(tracer.clone())
            .with_level(true)
            .and_then(PastSpanLayer::new(tracer))
    }

    /// Every span that has finished once the span named `name` has. A span
    /// ends when the last task that carries it does, which can be a moment
    /// after the work it covers returns.
    ///
    /// # Panics
    ///
    /// Panics when no span named `name` finishes within 60 s, the bound
    /// `coral_test_support::EVENTUALLY` gives, which this crate cannot
    /// name: only a broken test waits that long.
    pub async fn finished_with(&self, name: &str) -> Vec<SpanData> {
        const STEP: std::time::Duration = std::time::Duration::from_millis(5);
        for _ in 0..12_000 {
            let spans = self.finished();
            if spans.iter().any(|span| span.name == name) {
                return spans;
            }
            tokio::time::sleep(STEP).await;
        }
        panic!("no span {name} finished within 60 s");
    }

    /// Every span that has finished so far.
    ///
    /// # Panics
    ///
    /// Panics when the in-memory exporter fails.
    #[must_use]
    pub fn finished(&self) -> Vec<SpanData> {
        self.provider.force_flush().expect("flush captured spans");
        self.exporter
            .get_finished_spans()
            .expect("read captured spans")
    }
}

/// The [`SpanCapture`] of a whole test binary, installed once as
/// [`SpanCapture`] says a binary with other tests needs.
///
/// # Panics
///
/// Panics when the process already has a global subscriber.
pub fn process_spans() -> &'static SpanCapture {
    static CAPTURE: std::sync::OnceLock<SpanCapture> = std::sync::OnceLock::new();
    CAPTURE.get_or_init(|| {
        let capture = SpanCapture::default();
        tracing::subscriber::set_global_default(capture.subscriber())
            .expect("install the span capture");
        capture
    })
}

/// Records what leaves the host: every span and log record the export filters
/// let through, with an operator filter that admits every target and level.
///
/// [`SpanCapture`] reads a span before those filters. A test that plants
/// private data reads this too, so it also covers a library's spans and events
/// and any crate it did not name. Spans reach it through a
/// [`SpanCapture::exporting_to`] capture, since a subscriber holds only one
/// layer that gives spans trace context; log records through
/// [`ExportCapture::log_layer`].
#[derive(Debug, Clone)]
pub struct ExportCapture {
    spans: InMemorySpanExporter,
    logs: InMemoryLogExporter,
    logger: SdkLoggerProvider,
}

impl Default for ExportCapture {
    fn default() -> Self {
        Self::over(SdkLoggerProvider::builder())
    }
}

impl ExportCapture {
    /// A capture whose log records also go to `other`, such as an exporter
    /// that fails, so tests can show what export does not change.
    #[must_use]
    pub fn beside<E>(other: E) -> Self
    where
        E: LogExporter + 'static,
    {
        Self::over(SdkLoggerProvider::builder().with_simple_exporter(other))
    }

    fn over(logger: LoggerProviderBuilder) -> Self {
        let logs = InMemoryLogExporter::default();
        let logger = logger
            .with_log_processor(OtlpLogFilter::new(SimpleLogProcessor::new(logs.clone())))
            .build();
        Self {
            spans: InMemorySpanExporter::default(),
            logs,
            logger,
        }
    }

    /// A layer that sends every event through the log export filter, as
    /// application bootstrap wires it.
    #[must_use]
    pub fn log_layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: tracing::Subscriber + for<'span> LookupSpan<'span>,
    {
        OpenTelemetryTracingBridge::new(&self.logger)
    }

    /// A subscriber that sends every event through the log export filter,
    /// for a test that needs no other layer.
    #[must_use]
    pub fn log_subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
        tracing_subscriber::Registry::default().with(self.log_layer())
    }

    /// Everything that has left so far, as text to search.
    ///
    /// # Panics
    ///
    /// Panics when an in-memory exporter fails.
    #[must_use]
    pub fn text(&self) -> String {
        self.logger.force_flush().expect("flush exported logs");
        let spans = self
            .spans
            .get_finished_spans()
            .expect("read exported spans");
        let logs = self.logs.get_emitted_logs().expect("read exported logs");
        format!("{spans:?}{logs:?}")
    }

    /// Every span that has left so far, with the attributes the filter kept.
    ///
    /// # Panics
    ///
    /// Panics when the in-memory exporter fails.
    #[must_use]
    pub fn spans(&self) -> Vec<SpanData> {
        self.spans
            .get_finished_spans()
            .expect("read exported spans")
    }

    /// Every log record that has left so far, each as text to search, so a
    /// test can read one record's message beside its own attributes.
    ///
    /// # Panics
    ///
    /// Panics when the in-memory exporter fails.
    #[must_use]
    pub fn log_records(&self) -> Vec<String> {
        self.logger.force_flush().expect("flush exported logs");
        self.logs
            .get_emitted_logs()
            .expect("read exported logs")
            .iter()
            .map(|record| format!("{record:?}"))
            .collect()
    }

    /// The log records that have left so far whose text holds `text`.
    #[must_use]
    pub fn log_records_with(&self, text: &str) -> Vec<String> {
        self.log_records()
            .into_iter()
            .filter(|record| record.contains(text))
            .collect()
    }
}

/// The spans of `spans` named `name` whose parent is `parent`.
#[must_use]
pub fn children<'a>(spans: &'a [SpanData], parent: &SpanData, name: &str) -> Vec<&'a SpanData> {
    let parent = parent.span_context.span_id();
    spans
        .iter()
        .filter(|span| span.name == name && span.parent_span_id == parent)
        .collect()
}

/// The value of `span`'s attribute `key`, as text.
#[must_use]
pub fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

/// Records every Coral metric in memory.
///
/// Scope [`MetricCapture::subscriber`] to a test with
/// `tracing::subscriber::set_default`, or add [`MetricCapture::layer`] to a
/// subscriber that needs other layers too. Domain code records through the
/// current dispatcher, so work on another thread, such as a blocking task,
/// records nothing unless it runs under the same subscriber.
#[derive(Debug, Clone)]
pub struct MetricCapture {
    provider: opentelemetry_sdk::metrics::SdkMeterProvider,
    exporter: opentelemetry_sdk::metrics::InMemoryMetricExporter,
    metrics: crate::metric::Metrics,
}

impl Default for MetricCapture {
    fn default() -> Self {
        let exporter = opentelemetry_sdk::metrics::InMemoryMetricExporter::default();
        let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(
                opentelemetry_sdk::metrics::PeriodicReader::builder(exporter.clone()).build(),
            )
            .build();
        let metrics = crate::metric::Metrics::new(&provider);
        Self {
            provider,
            exporter,
            metrics,
        }
    }
}

/// One exported data point of a Coral metric.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricPoint {
    /// The instrument's name.
    pub name: String,
    /// The instrument's unit.
    pub unit: String,
    /// `counter`, `gauge` or `histogram`.
    pub kind: &'static str,
    /// The point's attributes, by key.
    pub attributes: std::collections::BTreeMap<String, String>,
    /// A counter's sum, a gauge's value, or a histogram's sum.
    pub value: f64,
    /// A histogram's count, or 1.
    pub count: u64,
}

/// An exported floating-point histogram's explicit bucket layout.
#[derive(Debug)]
pub struct HistogramBuckets {
    /// Upper bounds in the instrument's unit.
    pub bounds: Vec<f64>,
    /// Bucket counts, including the final overflow bucket.
    pub counts: Vec<u64>,
}

impl MetricCapture {
    /// The catalog this capture records, for code that takes it explicitly.
    #[must_use]
    pub fn metrics(&self) -> crate::metric::Metrics {
        self.metrics.clone()
    }

    /// A subscriber through which domain code records to this capture. It
    /// keeps no spans: a span that ends on another thread closes its parent
    /// through that thread's subscriber, which would not hold a span kept
    /// here.
    #[must_use]
    pub fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
        Spanless.with(self.layer())
    }

    /// The layer through which domain code records to this capture.
    #[must_use]
    pub fn layer(&self) -> crate::metric::MetricsLayer {
        self.metrics.layer()
    }

    /// Every point recorded so far, cumulatively.
    ///
    /// # Panics
    ///
    /// Panics when the in-memory exporter fails.
    #[must_use]
    pub fn points(&self) -> Vec<MetricPoint> {
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        self.provider.force_flush().expect("flush captured metrics");
        let exported = self
            .exporter
            .get_finished_metrics()
            .expect("read captured metrics");
        let Some(last) = exported.last() else {
            return Vec::new();
        };
        let mut points = Vec::new();
        for scope in last.scope_metrics() {
            for metric in scope.metrics() {
                let point = |kind, attributes: Vec<&opentelemetry::KeyValue>, value: f64, count| {
                    MetricPoint {
                        name: metric.name().to_string(),
                        unit: metric.unit().to_string(),
                        kind,
                        attributes: attributes
                            .into_iter()
                            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                            .collect(),
                        value,
                        count,
                    }
                };
                macro_rules! points {
                    ($data:expr, $as_f64:expr) => {
                        match $data {
                            MetricData::Sum(sum) => points.extend(sum.data_points().map(|p| {
                                point("counter", p.attributes().collect(), $as_f64(p.value()), 1)
                            })),
                            MetricData::Gauge(gauge) => {
                                points.extend(gauge.data_points().map(|p| {
                                    point("gauge", p.attributes().collect(), $as_f64(p.value()), 1)
                                }))
                            }
                            MetricData::Histogram(histogram) => {
                                points.extend(histogram.data_points().map(|p| {
                                    point(
                                        "histogram",
                                        p.attributes().collect(),
                                        $as_f64(p.sum()),
                                        p.count(),
                                    )
                                }));
                            }
                            MetricData::ExponentialHistogram(_) => {}
                        }
                    };
                }
                match metric.data() {
                    AggregatedMetrics::F64(data) => points!(data, |v: f64| v),
                    AggregatedMetrics::U64(data) => points!(data, u64_value),
                    AggregatedMetrics::I64(data) => points!(data, i64_value),
                }
            }
        }
        points
    }

    /// Explicit buckets for each floating-point histogram point named `name`.
    ///
    /// # Panics
    ///
    /// Panics when the in-memory exporter fails.
    #[must_use]
    pub fn histogram_buckets(&self, name: &str) -> Vec<HistogramBuckets> {
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        self.provider
            .force_flush()
            .expect("flush captured histograms");
        let exported = self
            .exporter
            .get_finished_metrics()
            .expect("read captured histograms");
        let mut points = Vec::new();
        if let Some(resource) = exported.last() {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics().filter(|metric| metric.name() == name) {
                    if let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data()
                    {
                        points.extend(histogram.data_points().map(|point| HistogramBuckets {
                            bounds: point.bounds().collect(),
                            counts: point.bucket_counts().collect(),
                        }));
                    }
                }
            }
        }
        points
    }

    /// The captured values of the instrument `name`, in export order.
    #[must_use]
    pub fn values(&self, name: &str) -> Vec<f64> {
        self.named(name)
            .into_iter()
            .map(|point| point.value)
            .collect()
    }

    /// The points of the instrument `name`.
    #[must_use]
    pub fn named(&self, name: &str) -> Vec<MetricPoint> {
        self.points()
            .into_iter()
            .filter(|point| point.name == name)
            .collect()
    }
}

#[expect(clippy::cast_precision_loss, reason = "test values are small")]
const fn u64_value(value: u64) -> f64 {
    value as f64
}

#[expect(clippy::cast_precision_loss, reason = "test values are small")]
const fn i64_value(value: i64) -> f64 {
    value as f64
}

/// A subscriber that enables no span or event.
struct Spanless;

impl tracing::Subscriber for Spanless {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, _event: &tracing::Event<'_>) {}

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}
