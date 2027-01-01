"""Kafka transport and validation. All network calls belong on background threads."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable
import json
import re
import threading

MAX_PREVIEW = 65_536  # bytes retained per displayed key/value
AUTO_PARTITION = "Automatic (key/default)"
ALL_PARTITIONS = "All (group subscription)"
OFFSET_EARLIEST = "Earliest"
OFFSET_LATEST = "Latest"
OFFSET_SPECIFIC = "Specific offset"


class ValidationError(ValueError):
    pass


@dataclass(frozen=True)
class Security:
    protocol: str = "PLAINTEXT"
    mechanism: str = "SCRAM-SHA-512"
    username: str = ""
    password: str = field(default="", repr=False)
    ca: str = ""
    certificate: str = ""
    private_key: str = ""
    key_password: str = field(default="", repr=False)

    def to_config(self) -> dict[str, Any]:
        if self.protocol not in {"PLAINTEXT", "SSL", "SASL_SSL"}:
            raise ValidationError("Select PLAINTEXT, SSL or SASL_SSL.")
        out: dict[str, Any] = {"security.protocol": self.protocol}
        if self.protocol in {"SSL", "SASL_SSL"}:
            out["enable.ssl.certificate.verification"] = True
            out["ssl.endpoint.identification.algorithm"] = "https"
            if self.ca:
                out["ssl.ca.location"] = self.ca
            if bool(self.certificate) != bool(self.private_key):
                raise ValidationError("For mTLS, specify both the client certificate and private key.")
            if self.certificate:
                out["ssl.certificate.location"] = self.certificate
                out["ssl.key.location"] = self.private_key
                if self.key_password:
                    out["ssl.key.password"] = self.key_password
        if self.protocol == "SASL_SSL":
            if self.mechanism not in {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}:
                raise ValidationError("Select a supported SASL mechanism.")
            if not self.username or not self.password:
                raise ValidationError("SASL_SSL requires a username and password.")
            out.update({"sasl.mechanism": self.mechanism, "sasl.username": self.username,
                        "sasl.password": self.password})
        return out

    def redact(self, value: Any) -> str:
        text = str(value)
        for secret in (self.password, self.key_password):
            if secret:
                text = text.replace(secret, "[redacted]")
        return text


@dataclass(frozen=True)
class Connection:
    bootstrap: str
    client_id: str
    security: Security = field(default_factory=Security)

    def config(self) -> dict[str, Any]:
        bootstrap = validate_bootstrap(self.bootstrap)
        return {"bootstrap.servers": bootstrap, "client.id": self.client_id,
                "allow.auto.create.topics": False, "socket.timeout.ms": 10_000,
                **self.security.to_config()}


@dataclass(frozen=True)
class ConsumerOptions:
    topic: str
    partition: int | None
    group: str
    start: str = OFFSET_EARLIEST
    specific_offset: int | None = None
    commit: bool = False

    def validate(self) -> None:
        validate_topic(self.topic)
        if self.partition is not None and (not isinstance(self.partition, int) or self.partition < 0):
            raise ValidationError("Partition must be a non-negative integer.")
        if self.partition is None:
            if not self.group.strip():
                raise ValidationError("Enter a consumer group ID.")
            if self.start not in {OFFSET_EARLIEST, OFFSET_LATEST}:
                raise ValidationError("A group subscription supports Earliest or Latest; existing committed offsets take precedence.")
        elif self.commit:
            raise ValidationError("Manual partition readers do not commit offsets in this workbench.")
        if self.start not in {OFFSET_EARLIEST, OFFSET_LATEST, OFFSET_SPECIFIC}:
            raise ValidationError("Unknown offset setting.")
        if self.start == OFFSET_SPECIFIC and (self.specific_offset is None or self.specific_offset < 0):
            raise ValidationError("Enter a non-negative starting offset.")


@dataclass(frozen=True)
class Record:
    time: str
    direction: str
    topic: str
    partition: int
    offset: int
    key: str
    value: str
    status: str


def validate_bootstrap(bootstrap: str) -> str:
    values = [item.strip() for item in bootstrap.split(",")]
    if not values or any(not item for item in values):
        raise ValidationError("Enter bootstrap servers as host:port, separated by commas.")
    for value in values:
        if "://" in value or any(ch.isspace() for ch in value):
            raise ValidationError("Use host:port, not an HTTP URL.")
        if value.startswith("["):
            match = re.fullmatch(r"\[[0-9A-Fa-f:.%\w-]+\]:(\d+)", value)
        else:
            match = re.fullmatch(r"[A-Za-z0-9_.-]+:(\d+)", value)
        if not match or not 1 <= int(match.group(1)) <= 65535:
            raise ValidationError(f"Invalid server address: {value}. Expected host:port.")
    return ",".join(values)


def validate_topic(topic: str) -> str:
    topic = topic.strip()
    if not topic or len(topic) > 249 or topic in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9._-]+", topic):
        raise ValidationError("Enter a valid Kafka topic (letters, digits, dot, underscore or hyphen).")
    if topic.startswith("__"):
        raise ValidationError("Internal Kafka topics are excluded from this learning workbench.")
    return topic


def parse_partition(value: str) -> int | None:
    if value in {AUTO_PARTITION, ALL_PARTITIONS}:
        return None
    if not re.fullmatch(r"\d+", value.strip()):
        raise ValidationError("Choose automatic/all partitions or enter a non-negative partition number.")
    partition = int(value.strip())
    if partition > 2_147_483_647:
        raise ValidationError("Partition number is too large.")
    return partition


def encode_message(key: str, message: str, json_mode: bool) -> tuple[bytes | None, bytes]:
    if json_mode:
        try:
            # Python accepts NaN by default; Kafka is bytes but strict JSON is useful for learning.
            json.loads(message, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(f"Invalid JSON constant {value}")))
        except (ValueError, json.JSONDecodeError) as exc:
            raise ValidationError(f"Invalid JSON value: {exc}") from exc
    return (key.encode("utf-8") if key else None, message.encode("utf-8"))


def preview_bytes(value: bytes | None) -> str:
    if value is None:
        return "(null)"
    if not isinstance(value, bytes):
        value = str(value).encode("utf-8", "replace")
    clipped = value[:MAX_PREVIEW]
    out = clipped.decode("utf-8", errors="replace")
    if len(value) > len(clipped):
        out += f"\n[Preview truncated: {len(value):,} bytes total]"
    return out


def now_string() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%H:%M:%S")


def message_time(message: Any) -> str:
    try:
        _, timestamp = message.timestamp()
        if timestamp is not None and timestamp >= 0:
            return datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).astimezone().strftime("%H:%M:%S")
    except (ValueError, OverflowError, TypeError, AttributeError, OSError):
        pass
    return now_string()


def load_kafka():
    import confluent_kafka
    return confluent_kafka


def read_metadata(client: Any, timeout: float = 10.0) -> dict[str, list[int]]:
    # No topic argument: requesting an unknown topic by name may cause its creation
    # on some clusters. Also explicitly disable client-side autocreation in config.
    raw = client.list_topics(timeout=timeout)
    if not raw.brokers:
        raise RuntimeError("No Kafka brokers were returned. Check bootstrap server and advertised listeners.")
    result: dict[str, list[int]] = {}
    for name, metadata in raw.topics.items():
        if not name.startswith("__") and metadata.error is None:
            result[name] = sorted(int(partition) for partition in metadata.partitions)
    return dict(sorted(result.items()))


def fetch_metadata(connection: Connection, kafka: Any = None) -> dict[str, list[int]]:
    kafka = kafka or load_kafka()
    client = kafka.Producer(connection.config())
    return read_metadata(client)


def ensure_topic(metadata: dict[str, list[int]], topic: str, partition: int | None) -> None:
    if topic not in metadata:
        raise ValidationError(f"Topic '{topic}' is not visible to this client. Create it explicitly via Create topic or check Describe authorization. Producer/consumer sessions never create topics implicitly.")
    if partition is not None and partition not in metadata[topic]:
        raise ValidationError(f"Partition {partition} does not exist on {topic}; available partitions: {', '.join(map(str, metadata[topic]))}.")


class ProducerSession:
    """One reusable producer per workbench process; serialized sends only."""

    def __init__(self, kafka: Any = None):
        self.kafka = kafka
        self.client = None
        self.connection: Connection | None = None
        self.metadata: dict[str, list[int]] = {}
        self._lock = threading.Lock()

    def send(self, connection: Connection, topic: str, partition: int | None,
             key: bytes | None, value: bytes) -> Record:
        topic = validate_topic(topic)
        if partition is not None and partition < 0:
            raise ValidationError("Partition must be non-negative.")
        with self._lock:
            kafka = self.kafka or load_kafka()
            if self.client is None or self.connection != connection:
                self.client = kafka.Producer({**connection.config(), "enable.idempotence": True,
                    "acks": "all", "message.timeout.ms": 10_000, "request.timeout.ms": 8_000})
                self.connection = connection
                self.metadata = {}
            # Check visible existing topics before writing. Refresh metadata when
            # an unknown topic/partition is requested, allowing newly created topics.
            if topic not in self.metadata or (partition is not None and partition not in self.metadata[topic]):
                self.metadata = read_metadata(self.client)
            ensure_topic(self.metadata, topic, partition)
            delivered: list[Any] = []

            def callback(error, message):
                delivered.append((error, message))

            kwargs = {"key": key, "value": value, "on_delivery": callback}
            if partition is not None:
                kwargs["partition"] = partition
            self.client.produce(topic, **kwargs)
            remaining = self.client.flush(13.0)
            if remaining or not delivered:
                # Drop the old client reference; never blindly repeat a possibly delivered record.
                self.client = None
                self.metadata = {}
                raise RuntimeError("Delivery outcome unknown (timeout). Check the topic before sending again.")
            error, msg = delivered[0]
            if error is not None:
                raise RuntimeError(f"Broker delivery failed: {error}. Inspect the topic before retrying.")
            return Record(message_time(msg), "Sent", msg.topic(), msg.partition(), msg.offset(),
                          preview_bytes(key), preview_bytes(value), "Acknowledged")


class ConsumerSession:
    """One consumer on one worker thread; all Kafka methods on that thread."""

    def __init__(self, kafka: Any = None):
        self.kafka = kafka

    def run(self, connection: Connection, options: ConsumerOptions, stop: threading.Event,
            on_record: Callable[[Record], bool | None], on_status: Callable[[str], None]) -> None:
        options.validate()
        topic = validate_topic(options.topic)
        kafka = self.kafka or load_kafka()
        group_mode = options.partition is None
        # Direct assignment uses a unique internal group ID and never joins a
        # subscribed group or commits to the ID typed by the user.
        group = options.group.strip() if group_mode else f"{connection.client_id}-direct"
        cfg = {**connection.config(), "group.id": group, "enable.auto.commit": False,
               "enable.auto.offset.store": False, "auto.offset.reset": "latest" if options.start == OFFSET_LATEST else "earliest",
               "enable.partition.eof": False}
        c = kafka.Consumer(cfg)
        try:
            metadata = read_metadata(c)
            ensure_topic(metadata, topic, options.partition)
            if stop.is_set():
                return
            if group_mode:
                def on_assign(consumer, partitions):
                    parts = ", ".join(str(p.partition) for p in partitions) or "none"
                    on_status(f"Assigned partition(s): {parts} · group {group}")
                def on_revoke(consumer, partitions):
                    parts = ", ".join(str(p.partition) for p in partitions) or "none"
                    on_status(f"Rebalance: revoked partition(s) {parts}")
                c.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke)
                on_status(f"Joining group {group} · waiting for assignment")
            else:
                if options.start == OFFSET_SPECIFIC:
                    offset = options.specific_offset
                    # Explicit starting offsets are bounded by the current retained range.
                    low, high = c.get_watermark_offsets(kafka.TopicPartition(topic, options.partition), timeout=10.0)
                    if not low <= offset <= high:
                        raise ValidationError(f"Starting offset is outside retained range {low}–{high} (end is allowed).")
                else:
                    offset = kafka.OFFSET_BEGINNING if options.start == OFFSET_EARLIEST else kafka.OFFSET_END
                if stop.is_set():
                    return
                c.assign([kafka.TopicPartition(topic, options.partition, offset)])
                on_status(f"Direct reader · partition {options.partition} · no group commits")
            while not stop.is_set():
                msg = c.poll(0.35)
                if msg is None:
                    continue
                if msg.error():
                    error = msg.error()
                    if error.code() == kafka.KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Consumer error: {error}")
                receipt = Record(message_time(msg), "Received", msg.topic(), msg.partition(), msg.offset(),
                                 preview_bytes(msg.key()), preview_bytes(msg.value()),
                                 "Received · commit requested" if group_mode and options.commit else "Received · not committed")
                if on_record(receipt) is False:
                    break
                if group_mode and options.commit:
                    # Intentionally explicit and synchronous: predictable for the lab.
                    # Commit after the record is handed to the app's display queue.
                    result = c.commit(message=msg, asynchronous=False)
                    for entry in result or []:
                        if entry.error is not None:
                            raise RuntimeError(f"Offset commit failed: {entry.error}")
                    on_status(f"Committed next offset {msg.offset()+1} · P{msg.partition()} · group {group}")
        finally:
            c.close()
