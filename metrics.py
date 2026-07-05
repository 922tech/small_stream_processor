from prometheus_client import Counter, Gauge, Histogram, CollectorRegistry, REGISTRY


class StreamMetrics:
    """Prometheus metrics for the streaming pipeline."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or REGISTRY
        self.frames_processed = Counter(
            "frames_processed_total",
            "Total number of frames with detection results delivered",
            registry=self.registry,
        )
        self.queue_depth = Gauge(
            "queue_depth",
            "Current Redis stream length",
            ["stream"],
            registry=self.registry,
        )
        self.inference_latency = Histogram(
            "inference_latency_seconds",
            "Per-frame inference latency in seconds",
            buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
            registry=self.registry,
        )

    def record_detection(self, latency_ms: float) -> None:
        self.frames_processed.inc()
        self.inference_latency.observe(latency_ms / 1000.0)

    def update_queue_depth(self, stream: str, depth: int) -> None:
        self.queue_depth.labels(stream=stream).set(depth)
