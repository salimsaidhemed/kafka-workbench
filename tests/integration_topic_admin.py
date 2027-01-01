"""Opt-in live smoke test for the disposable, loopback-only CI broker.

Not discovered by the default offline pattern. Never pass a production cluster.
CI removes the entire container, not individual Kafka topics.
"""
import os
import threading
import time
import unittest
import uuid

from kafka_client import (Connection, ConsumerOptions, ProducerSession,
                          ConsumerSession, fetch_metadata)
from topic_admin import TopicSpec, create_topic, TopicAlreadyExists, TopicCreationRejected

class LiveTopicAdminTests(unittest.TestCase):
    def test_create_discover_produce_consume(self):
        if os.environ.get("WORKBENCH_LIVE_BROKER") != "127.0.0.1:9092":
            self.skipTest("Requires explicitly opted-in, disposable loopback CI broker")
        name = "workbench-ci-" + uuid.uuid4().hex[:12]
        connection = Connection("127.0.0.1:9092", name + "-client")
        spec = TopicSpec(name, 3, 1)
        # Ensure actual metadata validation prevents too many replicas before writing.
        with self.assertRaises(TopicCreationRejected):
            create_topic(connection, TopicSpec(name, 3, 2))
        result = create_topic(connection, spec)
        self.assertEqual(result.spec, spec)
        # CreateTopics acknowledgment can precede metadata propagation.
        deadline = time.monotonic() + 20
        visible = result.metadata or {}
        while visible.get(name) != [0,1,2] and time.monotonic() < deadline:
            time.sleep(.5)
            visible = fetch_metadata(connection)
        self.assertEqual(visible.get(name), [0,1,2])
        with self.assertRaises(TopicAlreadyExists):
            create_topic(connection, spec)
        # A new producer should accept the topic without a restart or CLI.
        record = ProducerSession().send(connection, name, 2, b"api", b'{"service":"api","status":"UP"}')
        self.assertEqual(record.partition, 2)
        self.assertEqual(record.status, "Acknowledged")
        stop = threading.Event()
        found = []
        def receive(receipt):
            found.append(receipt)
            stop.set()
            return True
        timer = threading.Timer(20, stop.set)
        timer.start()
        try:
            ConsumerSession().run(connection, ConsumerOptions(name, 2, name+"-group"), stop, receive, lambda _: None)
        finally:
            timer.cancel()
        self.assertTrue(found, "Direct reader did not receive the acknowledged record")
        self.assertEqual((found[0].topic,found[0].partition,found[0].offset,found[0].key,found[0].value),
                         (record.topic,record.partition,record.offset,record.key,record.value))

if __name__ == "__main__":
    unittest.main()
