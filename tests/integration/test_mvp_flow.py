from __future__ import annotations

import os
import time

import pytest
import requests
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest


API_GATEWAY_URL = os.getenv("API_GATEWAY_URL", "http://localhost:8080")
TRANSACTION_SERVICE_URL = os.getenv("TRANSACTION_SERVICE_URL", "http://localhost:8082")
WORKER_URL = os.getenv("INTEGRATION_WORKER_URL", "http://localhost:8083")
PROVIDER_URL = os.getenv("EXTERNAL_PROVIDER_URL", "http://localhost:8084")
NORMALIZER_URL = os.getenv("TELEMETRY_NORMALIZER_URL", "http://localhost:8090")
CORRELATOR_URL = os.getenv("TELEMETRY_CORRELATOR_URL", "http://localhost:8091")
ANOMALY_ENGINE_URL = os.getenv("ANOMALY_ENGINE_URL", "http://localhost:8092")
DASHBOARD_BACKEND_URL = os.getenv("DASHBOARD_BACKEND_URL", "http://localhost:8094")
RABBITMQ_MANAGEMENT_URL = os.getenv("RABBITMQ_MANAGEMENT_URL", "http://localhost:15672")
RABBITMQ_MANAGEMENT_USER = os.getenv("RABBITMQ_MANAGEMENT_USER", "guest")
RABBITMQ_MANAGEMENT_PASSWORD = os.getenv("RABBITMQ_MANAGEMENT_PASSWORD", "guest")
TRANSACTION_QUEUE = os.getenv("TRANSACTION_QUEUE", "integration.transaction.created")
TRANSACTION_DLQ = os.getenv("TRANSACTION_DLQ", "integration.transaction.created.dlq")


def get_json(url: str, timeout: int = 10) -> dict:
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    return response.json()


def post_json(url: str, payload: dict, timeout: int = 20) -> dict:
    response = requests.post(url, json=payload, timeout=timeout)
    response.raise_for_status()
    return response.json()


def service_available(url: str) -> bool:
    try:
        response = requests.get(url, timeout=3)
        return response.status_code == 200
    except requests.RequestException:
        return False


def rabbitmq_get_queue(queue_name: str) -> dict:
    response = requests.get(
        f"{RABBITMQ_MANAGEMENT_URL}/api/queues/%2F/{queue_name}",
        auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
        timeout=5,
    )
    if response.status_code == 404:
        return {}
    response.raise_for_status()
    return response.json()


def rabbitmq_purge_queue(queue_name: str) -> None:
    response = requests.delete(
        f"{RABBITMQ_MANAGEMENT_URL}/api/queues/%2F/{queue_name}/contents",
        auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
        timeout=5,
    )
    if response.status_code not in (204, 404):
        response.raise_for_status()


def rabbitmq_delete_queue(queue_name: str) -> None:
    response = requests.delete(
        f"{RABBITMQ_MANAGEMENT_URL}/api/queues/%2F/{queue_name}",
        auth=(RABBITMQ_MANAGEMENT_USER, RABBITMQ_MANAGEMENT_PASSWORD),
        timeout=5,
    )
    if response.status_code not in (204, 404):
        response.raise_for_status()


def ensure_transaction_queue_has_dlq_arguments() -> None:
    rabbitmq_purge_queue(TRANSACTION_QUEUE)
    rabbitmq_delete_queue(TRANSACTION_QUEUE)
    deadline = time.time() + 30
    last = {}
    while time.time() < deadline:
        last = rabbitmq_get_queue(TRANSACTION_QUEUE)
        arguments = last.get("arguments") or {}
        if arguments.get("x-dead-letter-exchange"):
            return
        time.sleep(1)
    raise AssertionError(f"transaction queue was not recreated with DLQ arguments: {last}")


def wait_for_worker_health(timeout_seconds: int = 45) -> dict:
    deadline = time.time() + timeout_seconds
    last_error = None
    while time.time() < deadline:
        try:
            return get_json(f"{WORKER_URL}/health")
        except requests.RequestException as exc:
            last_error = exc
            time.sleep(2)
    raise AssertionError(f"integration worker did not become healthy: {last_error}")


def wait_for_queue_messages(queue_name: str, min_messages: int = 1, timeout_seconds: int = 30) -> dict:
    deadline = time.time() + timeout_seconds
    last = {}
    while time.time() < deadline:
        last = rabbitmq_get_queue(queue_name)
        total = int(last.get("messages", 0) or 0)
        if total >= min_messages:
            return last
        time.sleep(1)
    raise AssertionError(f"queue {queue_name} did not reach {min_messages} messages: {last}")


def wait_for_queue_messages_via_dashboard(min_dlq_messages: int = 1, timeout_seconds: int = 30) -> dict:
    deadline = time.time() + timeout_seconds
    last = {}
    while time.time() < deadline:
        last = get_json(f"{DASHBOARD_BACKEND_URL}/queues/status")
        total = int(last["dead_letter_queue"].get("messages", 0) or 0)
        if total >= min_dlq_messages:
            return last
        time.sleep(1)
    raise AssertionError(f"dashboard DLQ did not reach {min_dlq_messages} messages: {last}")


def wait_for_recent_telemetry(event_type: str, service_names: set[str] | None = None, timeout_seconds: int = 30) -> dict:
    deadline = time.time() + timeout_seconds
    last = {}
    while time.time() < deadline:
        last = get_json(f"{NORMALIZER_URL}/events/recent?event_type={event_type}&limit=100")
        events = last.get("events", [])
        if service_names is None and events:
            return events[0]
        for event in events:
            if event.get("service_name") in service_names:
                return event
        time.sleep(1)
    raise AssertionError(f"recent telemetry event not found for {event_type}: {last}")


def wait_for_transaction_trace_event(transaction_id: str, timeout_seconds: int = 30) -> dict:
    deadline = time.time() + timeout_seconds
    last = {}
    while time.time() < deadline:
        flow = get_json(f"{CORRELATOR_URL}/transactions/{transaction_id}/flow")
        trace_ids = {
            event.get("trace_id")
            for event in flow.get("flow", [])
            if event.get("trace_id")
        }
        if trace_ids:
            last = get_json(f"{NORMALIZER_URL}/events/recent?event_type=trace&limit=500")
            for event in last.get("events", []):
                if event.get("trace_id") in trace_ids:
                    return event
        time.sleep(1)
    raise AssertionError(f"durable transaction trace event not found for {transaction_id}: {last}")


@pytest.fixture(scope="session", autouse=True)
def require_stack() -> None:
    if not service_available(f"{API_GATEWAY_URL}/health"):
        pytest.skip("production-intelligence stack is not running")


def create_transaction(amount: float = 42.5) -> dict:
    return post_json(
        f"{API_GATEWAY_URL}/transactions",
        {"user_id": "demo-user", "amount": amount, "currency": "USD"},
    )


def wait_for_final_status(transaction_id: str, timeout_seconds: int = 20) -> dict:
    deadline = time.time() + timeout_seconds
    last = {}
    while time.time() < deadline:
        last = get_json(f"{TRANSACTION_SERVICE_URL}/transactions/{transaction_id}")
        if last["status"] in ("COMPLETED", "FAILED"):
            return last
        time.sleep(1)
    raise AssertionError(f"transaction did not finish: {last}")


def evaluate(transaction_id: str) -> dict:
    return post_json(
        f"{ANOMALY_ENGINE_URL}/anomalies/evaluate",
        {"transaction_id": transaction_id, "window_minutes": 30},
    )


def assert_has_finding(evaluation: dict, anomaly_type: str, root_cause_category: str | None = None) -> dict:
    matches = [
        finding for finding in evaluation["findings"]
        if finding["anomaly_type"] == anomaly_type
    ]
    assert matches, evaluation
    if root_cause_category is not None:
        assert any(finding["root_cause_category"] == root_cause_category for finding in matches), matches
    for finding in matches:
        assert 0 <= finding["score"] <= 1
        assert finding["severity"] in ("low", "medium", "high")
        assert "signal_scores" in finding
        assert "score_weights" in finding
    return matches[0]


def test_health_endpoints() -> None:
    services = [
        f"{API_GATEWAY_URL}/health",
        f"{TRANSACTION_SERVICE_URL}/health",
        f"{WORKER_URL}/health",
        f"{PROVIDER_URL}/health",
        f"{NORMALIZER_URL}/health",
        f"{CORRELATOR_URL}/health",
        f"{ANOMALY_ENGINE_URL}/health",
        f"{DASHBOARD_BACKEND_URL}/health",
    ]
    for url in services:
        assert get_json(url)["status"] == "ok"


def test_otlp_trace_and_log_payloads_are_durable() -> None:
    trace_request = ExportTraceServiceRequest()
    resource_span = trace_request.resource_spans.add()
    resource_attribute = resource_span.resource.attributes.add()
    resource_attribute.key = "service.name"
    resource_attribute.value.string_value = "otlp-test-service"
    scope_span = resource_span.scope_spans.add()
    span = scope_span.spans.add()
    span.trace_id = bytes.fromhex("11111111111111111111111111111111")
    span.span_id = bytes.fromhex("2222222222222222")
    span.name = "integration.test.trace"
    span.start_time_unix_nano = int(time.time() * 1_000_000_000)
    span.end_time_unix_nano = span.start_time_unix_nano + 1_000_000
    span_correlation = span.attributes.add()
    span_correlation.key = "correlation_id"
    span_correlation.value.string_value = "otlp-test-correlation"

    trace_response = requests.post(
        f"{NORMALIZER_URL}/v1/traces",
        data=trace_request.SerializeToString(),
        headers={"Content-Type": "application/x-protobuf"},
        timeout=10,
    )
    trace_response.raise_for_status()
    assert trace_response.json()["inserted"] == 1

    log_request = ExportLogsServiceRequest()
    resource_log = log_request.resource_logs.add()
    log_resource_attribute = resource_log.resource.attributes.add()
    log_resource_attribute.key = "service.name"
    log_resource_attribute.value.string_value = "otlp-test-service"
    scope_log = resource_log.scope_logs.add()
    log_record = scope_log.log_records.add()
    log_record.time_unix_nano = int(time.time() * 1_000_000_000)
    log_record.trace_id = bytes.fromhex("11111111111111111111111111111111")
    log_record.span_id = bytes.fromhex("2222222222222222")
    log_record.severity_text = "INFO"
    log_record.body.string_value = "integration test log"
    log_correlation = log_record.attributes.add()
    log_correlation.key = "correlation_id"
    log_correlation.value.string_value = "otlp-test-correlation"

    log_response = requests.post(
        f"{NORMALIZER_URL}/v1/logs",
        data=log_request.SerializeToString(),
        headers={"Content-Type": "application/x-protobuf"},
        timeout=10,
    )
    log_response.raise_for_status()
    assert log_response.json()["inserted"] == 1

    trace_event = wait_for_recent_telemetry("trace", {"otlp-test-service"})
    assert trace_event["trace_id"] == "11111111111111111111111111111111"
    assert trace_event["span_id"] == "2222222222222222"
    assert trace_event["correlation_id"] == "otlp-test-correlation"

    log_event = wait_for_recent_telemetry("log", {"otlp-test-service"})
    assert log_event["attributes"]["body"] == "integration test log"
    assert log_event["correlation_id"] == "otlp-test-correlation"

    invalid_trace_response = requests.post(
        f"{NORMALIZER_URL}/v1/traces",
        data=b"not an otlp protobuf payload",
        headers={"Content-Type": "application/x-protobuf"},
        timeout=10,
    )
    assert invalid_trace_response.status_code == 400


def test_normal_flow_slowdown_anomaly_and_reset() -> None:
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})

    warmup_ids = []
    for index in range(3):
        transaction = create_transaction(amount=30 + index)
        warmup_ids.append(transaction["transaction_id"])
        status = wait_for_final_status(transaction["transaction_id"])
        assert status["status"] == "COMPLETED"

    flow = get_json(f"{CORRELATOR_URL}/transactions/{warmup_ids[-1]}/flow")
    assert [event["event_type"] for event in flow["flow"]] == [
        "transaction.persisted",
        "outbox.enqueued",
        "queue.published",
        "queue.consumed",
        "external_provider.call",
        "transaction.status_updated",
    ]
    durable_trace = wait_for_transaction_trace_event(warmup_ids[-1])
    assert durable_trace["trace_id"]

    normal_evaluation = evaluate(warmup_ids[-1])
    assert normal_evaluation["findings"] == []
    assert normal_evaluation["baseline_status"]["provider_latency"]["ready"] is True
    assert normal_evaluation["features"]["telemetry_evidence"]["trace_count"] >= 1
    assert normal_evaluation["features"]["telemetry_evidence"]["services"]

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/external-provider-slowdown", {})
    slow_transaction = create_transaction(amount=99.9)
    slow_status = wait_for_final_status(slow_transaction["transaction_id"], timeout_seconds=30)
    assert slow_status["status"] == "COMPLETED"

    slowdown_evaluation = evaluate(slow_transaction["transaction_id"])
    latency_findings = [
        finding for finding in slowdown_evaluation["findings"]
        if finding["anomaly_type"] == "latency_anomaly"
    ]
    assert latency_findings
    assert all(0 <= finding["score"] <= 1 for finding in latency_findings)
    assert any(finding["severity"] in ("medium", "high") for finding in latency_findings)

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})
    reset_transaction = create_transaction(amount=15.25)
    reset_status = wait_for_final_status(reset_transaction["transaction_id"])
    assert reset_status["status"] == "COMPLETED"
    assert evaluate(reset_transaction["transaction_id"])["findings"] == []


def test_provider_outage_retries_to_failed_and_dlq() -> None:
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})
    ensure_transaction_queue_has_dlq_arguments()
    rabbitmq_purge_queue(TRANSACTION_DLQ)

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/external-provider-outage", {})
    transaction = create_transaction(amount=73.25)
    status = wait_for_final_status(transaction["transaction_id"], timeout_seconds=45)
    assert status["status"] == "FAILED"
    assert "retry exhausted" in (status.get("error_message") or "")

    flow = get_json(f"{CORRELATOR_URL}/transactions/{transaction['transaction_id']}/flow")
    event_types = [event["event_type"] for event in flow["flow"]]
    assert event_types.count("external_provider.call") >= 1
    assert "queue.retry_exhausted" in event_types
    assert event_types[-1] == "transaction.status_updated"

    dlq = wait_for_queue_messages(TRANSACTION_DLQ, min_messages=1)
    assert int(dlq.get("messages", 0) or 0) >= 1

    evaluation = evaluate(transaction["transaction_id"])
    assert_has_finding(evaluation, "dependency_flow_anomaly", "external_dependency_issue")
    assert evaluation["features"]["retry_count"] >= 1
    assert evaluation["features"]["error_rate"] > 0

    queue_status = get_json(f"{DASHBOARD_BACKEND_URL}/queues/status")
    assert queue_status["dead_letter_queue"]["messages"] >= 1
    assert queue_status["dead_letter_queue"]["sample_messages"]

    outbox_status = get_json(f"{DASHBOARD_BACKEND_URL}/outbox/status")
    assert outbox_status["counts"]["published"] >= 1
    assert "recent" in outbox_status

    incidents = get_json(f"{DASHBOARD_BACKEND_URL}/incidents/recent")["incidents"]
    assert incidents
    incident_id = incidents[0]["id"]
    acknowledged = requests.patch(
        f"{DASHBOARD_BACKEND_URL}/incidents/{incident_id}/status",
        json={"status": "acknowledged"},
        timeout=10,
    )
    acknowledged.raise_for_status()
    assert acknowledged.json()["incident"]["status"] == "acknowledged"
    resolved = requests.patch(
        f"{DASHBOARD_BACKEND_URL}/incidents/{incident_id}/status",
        json={"status": "resolved"},
        timeout=10,
    )
    resolved.raise_for_status()
    assert resolved.json()["incident"]["status"] == "resolved"

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})
    rabbitmq_purge_queue(TRANSACTION_DLQ)


def test_queue_consumer_crash_dead_letters_message_and_recovers() -> None:
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})
    ensure_transaction_queue_has_dlq_arguments()
    rabbitmq_purge_queue(TRANSACTION_DLQ)

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/queue-consumer-crash", {})
    transaction = create_transaction(amount=88.8)

    queue_status = wait_for_queue_messages_via_dashboard(min_dlq_messages=1, timeout_seconds=45)
    assert queue_status["dead_letter_queue"]["messages"] >= 1

    worker_health = wait_for_worker_health(timeout_seconds=60)
    assert worker_health["status"] == "ok"
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})

    status = get_json(f"{TRANSACTION_SERVICE_URL}/transactions/{transaction['transaction_id']}")
    assert status["status"] == "PENDING"

    rabbitmq_purge_queue(TRANSACTION_DLQ)


def test_deployment_regression_links_deployment_event_to_latency() -> None:
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})

    warmup_ids = []
    for index in range(3):
        transaction = create_transaction(amount=80 + index)
        warmup_ids.append(transaction["transaction_id"])
        assert wait_for_final_status(transaction["transaction_id"])["status"] == "COMPLETED"

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/deployment-regression", {})
    regressed = create_transaction(amount=123.45)
    assert wait_for_final_status(regressed["transaction_id"], timeout_seconds=30)["status"] == "COMPLETED"

    evaluation = evaluate(regressed["transaction_id"])
    assert evaluation["features"]["recent_deployments"]
    assert_has_finding(evaluation, "latency_anomaly", "deployment_regression")
    assert_has_finding(evaluation, "deployment_regression", "deployment_regression")

    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})


def test_infrastructure_failure_event_creates_infra_anomaly() -> None:
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/reset", {})
    post_json(f"{DASHBOARD_BACKEND_URL}/failure-scenarios/infrastructure-failure", {})

    transaction = create_transaction(amount=55.5)
    assert wait_for_final_status(transaction["transaction_id"])["status"] == "COMPLETED"

    evaluation = evaluate(transaction["transaction_id"])
    assert evaluation["features"]["recent_infra_events"]
    assert_has_finding(evaluation, "infrastructure_anomaly", "infrastructure_failure")
