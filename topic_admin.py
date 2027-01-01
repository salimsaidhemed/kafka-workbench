"""Explicit Kafka topic creation, independent of Qt and ordinary Kafka sessions.

The caller supplies a confirmed, immutable request. No metadata lookup or
producer/consumer operation invokes this module implicitly.
"""
from __future__ import annotations

from dataclasses import dataclass
from threading import Event
from typing import Any

from kafka_client import Connection, ValidationError, validate_topic

# A learning-focused limit to avoid accidentally requesting millions of
# partitions. Brokers may enforce lower limits. Kafka replication factor is
# a signed int16 and cannot exceed the number of eligible brokers.
MAX_PARTITIONS = 10_000
MAX_REPLICATION_FACTOR = 32_767
METADATA_TIMEOUT = 5.0
OPERATION_TIMEOUT = 8.0
REQUEST_TIMEOUT = 12.0
FUTURE_TIMEOUT = REQUEST_TIMEOUT + 2.0

class TopicAlreadyExists(ValidationError):
    """The broker or existing metadata indicates that the topic already exists."""

class TopicCreationRejected(ValidationError):
    """The operation was not submitted or Kafka explicitly rejected it."""

class TopicCreationUnknown(RuntimeError):
    """A submitted request may have been committed; never retry implicitly."""

@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int = 3
    replication_factor: int = 1

    def __post_init__(self):
        # Normalize the topic exactly once so the confirmation and request agree.
        if not isinstance(self.name, str):
            raise ValidationError("Enter a valid Kafka topic name.")
        object.__setattr__(self, "name", validate_topic(self.name))
        for value, maximum, label in (
            (self.partitions, MAX_PARTITIONS, "Partition count"),
            (self.replication_factor, MAX_REPLICATION_FACTOR, "Replication factor"),
        ):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValidationError(f"{label} must be a whole number between 1 and {maximum:,}.")

@dataclass(frozen=True)
class TopicCreationResult:
    """A successful CreateTopics response, plus independently observed metadata."""
    spec: TopicSpec
    # None = metadata request failed; () = successful, empty visible metadata.
    topics: tuple[tuple[str, tuple[int, ...]], ...] | None

    @property
    def metadata(self) -> dict[str, list[int]] | None:
        if self.topics is None:
            return None
        return {name: list(partitions) for name, partitions in self.topics}

    @property
    def ready(self) -> bool:
        metadata = self.metadata
        return metadata is not None and metadata.get(self.spec.name) == list(range(self.spec.partitions))

def _metadata(client: Any):
    # NEVER pass a topic argument: some brokers auto-create unknown named topics
    # when a metadata request names them. A cluster-wide read is safe.
    result = client.list_topics(timeout=METADATA_TIMEOUT)
    if not result.brokers:
        raise RuntimeError("No brokers returned in cluster metadata.")
    return result

def _visible_topics(metadata: Any) -> tuple[tuple[str, tuple[int, ...]], ...]:
    return tuple(sorted(
        (name, tuple(sorted(int(p) for p in topic.partitions)))
        for name, topic in metadata.topics.items()
        if not name.startswith("__") and topic.error is None
    ))

def _raise_submission_error(exc: Exception, kafka: Any, spec: TopicSpec, connection: Connection):
    # Deliberately whitelist only explicit rejection codes. Timeouts, disconnects,
    # unexpected errors and unknown codes are treated as ambiguous after dispatch.
    args = getattr(exc, "args", ())
    error = args[0] if isinstance(exc, kafka.KafkaException) and args else None
    code = error.code() if isinstance(error, kafka.KafkaError) else None
    if code == kafka.KafkaError.TOPIC_ALREADY_EXISTS:
        raise TopicAlreadyExists(f"Topic '{spec.name}' already exists. No existing topic was changed.") from None
    rejected_codes = {
        getattr(kafka.KafkaError, name, None)
        for name in (
            "TOPIC_AUTHORIZATION_FAILED", "CLUSTER_AUTHORIZATION_FAILED",
            "TOPIC_EXCEPTION", "INVALID_TOPIC_EXCEPTION", "INVALID_PARTITIONS", "INVALID_REPLICATION_FACTOR",
            "INVALID_REPLICA_ASSIGNMENT", "INVALID_CONFIG", "INVALID_REQUEST",
            "POLICY_VIOLATION", "UNSUPPORTED_VERSION", "SASL_AUTHENTICATION_FAILED",
        )
    } - {None}
    details = connection.security.redact(exc)[:800]
    if code is not None and code in rejected_codes:
        raise TopicCreationRejected(f"Topic creation rejected: {details}. No existing topic was altered.") from None
    raise TopicCreationUnknown(
        f"Creation outcome uncertain for '{spec.name}': {details}. "
        "Load topics to verify the broker state before deciding whether to retry. "
        "Workbench has not retried the request."
    ) from None

def create_topic(connection: Connection, spec: TopicSpec, cancel: Event | None = None,
                 *, kafka: Any = None, admin: Any = None) -> TopicCreationResult:
    """Create exactly one topic, only after metadata preflight and explicit approval.

    Called on a background worker; this function never changes an existing topic.
    A stop flag prevents submission before dispatch and skips the optional metadata
    refresh if the owner closes. An already-submitted operation cannot be undone.
    """
    if cancel is not None and cancel.is_set():
        raise TopicCreationRejected("Topic creation canceled before submission.")
    if kafka is None:
        import confluent_kafka as kafka
    if admin is None:
        from confluent_kafka import admin
    # TopicSpec validates at construction. The frozen connection supplies the exact
    # bootstrap and security configuration confirmed by the user.
    try:
        client = admin.AdminClient(connection.config())
        preflight = _metadata(client)
    except Exception as exc:
        raise TopicCreationRejected(
            f"Unable to check cluster metadata; no create request was sent. {connection.security.redact(exc)[:800]}"
        ) from None
    if spec.name in dict(_visible_topics(preflight)):
        raise TopicAlreadyExists(f"Topic '{spec.name}' already exists. No create request was sent.")
    broker_count = len(preflight.brokers)
    if spec.replication_factor > broker_count:
        raise TopicCreationRejected(
            f"Replication factor {spec.replication_factor} exceeds the {broker_count} broker(s) "
            "reported by cluster metadata. Verify the cluster or select a smaller factor. No create request was sent."
        )
    if cancel is not None and cancel.is_set():
        raise TopicCreationRejected("Topic creation canceled before submission.")
    try:
        topic = admin.NewTopic(spec.name, num_partitions=spec.partitions,
                               replication_factor=spec.replication_factor)
    except Exception as exc:
        raise TopicCreationRejected(f"Invalid topic request; no create request was sent. {connection.security.redact(exc)[:800]}") from None
    try:
        # Exactly one explicit operation, with bounded broker and client deadlines.
        # NewTopic never uses replication_factor=-1 or a broker-selected default.
        futures = client.create_topics([topic], operation_timeout=OPERATION_TIMEOUT,
                                       request_timeout=REQUEST_TIMEOUT, validate_only=False)
        futures[spec.name].result(timeout=FUTURE_TIMEOUT)
    except Exception as exc:
        _raise_submission_error(exc, kafka, spec, connection)
    # A successful broker response confirms creation. Metadata is a separate
    # read, possibly delayed by propagation or limited by Describe ACLs.
    if cancel is not None and cancel.is_set():
        return TopicCreationResult(spec, None)
    try:
        observed = _visible_topics(_metadata(client))
    except Exception:
        observed = None
    return TopicCreationResult(spec, observed)
