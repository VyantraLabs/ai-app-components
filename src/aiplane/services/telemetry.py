"""Switches the OpenTelemetry SDK on for one process, only when an OTLP endpoint is configured.

Why: the platform code talks to the OpenTelemetry API only, so without an SDK it costs nothing and
exports nothing. The exporters read the standard OTEL_* variables themselves (endpoint, headers,
timeouts); this module only builds the providers and names the service.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Callable

from .settings import Settings, SettingsError

log = logging.getLogger("aiplane.services.telemetry")

# Closed attribute set of the request metric (docs/OBSERVABILITY.md): nothing else may reach the exporter, whoever records it.
def metric_views() -> list:
    from opentelemetry.sdk.metrics.view import View  # the SDK is an optional extra

    return [View(instrument_name="http.server.request.duration",
                 attribute_keys={"http.request.method", "http.route", "http.response.status_code", "service"})]


def _headers(raw: str) -> dict[str, str]:
    pairs = (item.partition("=") for item in raw.split(",") if "=" in item)
    return {name.strip(): value.strip() for name, _, value in pairs}


def _temporal_metrics(settings: Settings) -> None:
    """Temporal's own SDK metrics (task latency, poll counts) through its Rust core, same endpoint."""
    try:
        from temporalio.runtime import OpenTelemetryConfig, Runtime, TelemetryConfig
    except ImportError:  # the bridge image has no temporalio
        return
    headers = _headers(settings.otlp_headers.get_secret_value()) if settings.otlp_headers else None
    config = OpenTelemetryConfig(url=str(settings.otlp_endpoint), headers=headers, http=True)
    Runtime.set_default(Runtime(telemetry=TelemetryConfig(metrics=config)), error_if_already_set=False)


def configure_telemetry(service: str, settings: Settings) -> Callable[[], None] | None:
    """Returns a function that flushes and stops the exporters, or None when export is off."""
    if not settings.otlp_endpoint:
        return None
    try:
        from opentelemetry import metrics, trace
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
            OTLPMetricExporter,
        )
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        if settings.mode == "production":
            raise SettingsError(
                "OTEL_EXPORTER_OTLP_ENDPOINT is set but this image has no OpenTelemetry SDK (the 'otel' extra)"
            ) from None
        log.warning("OTEL_EXPORTER_OTLP_ENDPOINT is set but the OpenTelemetry SDK is not installed: nothing is exported")
        return None
    named = {} if os.environ.get("OTEL_SERVICE_NAME") else {"service.name": service}  # the standard variable wins
    resource = Resource.create(named)
    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    meter_provider = MeterProvider(resource=resource, views=metric_views(), metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())])
    trace.set_tracer_provider(tracer_provider)
    metrics.set_meter_provider(meter_provider)
    _temporal_metrics(settings)

    def shutdown() -> None:
        tracer_provider.shutdown()
        meter_provider.shutdown()

    return shutdown
