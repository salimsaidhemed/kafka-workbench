"""GUI-independent session orchestration, bounded worker events and cancellation."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from queue import Empty, Full, Queue
from threading import Event, Thread
from typing import Callable, Any
from kafka_client import (Connection, ConsumerOptions, ProducerSession, ConsumerSession,
                          Security, encode_message, fetch_metadata)
from topic_admin import TopicSpec, create_topic

class EventKind(str, Enum):
    RECORD = "record"
    METADATA = "metadata"
    TOPIC_CREATED = "topic_created"
    STATUS = "status"
    ASSIGNMENT = "assignment"
    ERROR = "error"
    DONE = "done"

@dataclass(frozen=True)
class SessionEvent:
    kind: EventKind
    value: Any

class SessionController:
    """One serialized operation at a time; workers never reference Qt objects.

    The presentation thread owns busy state and drains the bounded queue.
    Kafka clients and potentially expensive encoding run on the worker.
    """
    def __init__(self, instance: str, producer=None, consumer=None, metadata_loader=None, topic_creator=None):
        self.instance = instance
        self.producer = producer if producer is not None else ProducerSession()
        self.consumer = consumer if consumer is not None else ConsumerSession()
        self.metadata_loader = metadata_loader or fetch_metadata
        self.topic_creator = topic_creator or create_topic
        self.events: Queue[SessionEvent] = Queue(maxsize=600)
        self.shutdown = Event()
        self.cancel: Event | None = None
        self.worker: Thread | None = None
        self.busy = ""

    def post(self, kind: EventKind, value: Any, cancel: Event | None = None) -> bool:
        while not self.shutdown.is_set() and not (cancel is not None and cancel.is_set()):
            try:
                self.events.put(SessionEvent(kind, value), timeout=.15)
                return True
            except Full:
                continue
        return False

    def start(self, name: str, action: Callable[[], None], security: Security) -> bool:
        if self.busy or self.shutdown.is_set():
            return False
        self.busy = name
        def run():
            try:
                action()
            except Exception as exc:
                self.post(EventKind.ERROR, security.redact(exc))
            finally:
                self.post(EventKind.DONE, name)
        self.worker = Thread(target=run, name=f"kafka-{name}-{self.instance}", daemon=True)
        self.worker.start()
        return True

    def load_topics(self, connection: Connection) -> bool:
        return self.start("metadata", lambda: self.post(EventKind.METADATA, self.metadata_loader(connection)),
                          connection.security)

    def create_topic(self, connection: Connection, spec: TopicSpec) -> bool:
        # The GUI has explicitly confirmed the target; no other operation calls
        # this method. Shutdown can prevent submission before dispatch.
        def action():
            result = self.topic_creator(connection, spec, self.shutdown)
            self.post(EventKind.TOPIC_CREATED, result)
        return self.start("create_topic", action, connection.security)

    def send(self, connection: Connection, topic: str, partition: int | None,
             key: str, value: str, json_mode: bool) -> bool:
        def action():
            encoded_key, encoded_value = encode_message(key, value, json_mode)
            result = self.producer.send(connection, topic, partition, encoded_key, encoded_value)
            self.post(EventKind.RECORD, result)
            self.post(EventKind.STATUS, f"Acknowledged by broker · {result.topic} · P{result.partition} · offset {result.offset}")
        return self.start("send", action, connection.security)

    def consume(self, connection: Connection, options: ConsumerOptions) -> bool:
        if self.busy or self.shutdown.is_set():
            return False
        cancel = Event()
        self.cancel = cancel
        def status(message: str):
            # Explicit cancellation also unblocks a backpressured worker.
            self.post(EventKind.ASSIGNMENT, message, cancel)
        def action():
            self.consumer.run(connection, options, cancel,
                              lambda record: self.post(EventKind.RECORD, record, cancel), status)
            self.post(EventKind.STATUS, "Consumer stopped · ready to start again")
        return self.start("consume", action, connection.security)

    def stop(self):
        if self.cancel is not None:
            self.cancel.set()

    def drain(self, limit: int = 80) -> list[SessionEvent]:
        events = []
        for _ in range(limit):
            try:
                event = self.events.get_nowait()
            except Empty:
                break
            if event.kind == EventKind.DONE:
                self.busy = ""
                self.cancel = None
            events.append(event)
        return events

    def close(self):
        self.stop()
        self.shutdown.set()
