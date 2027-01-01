"""Offline unit tests. Fake Kafka client; no broker is contacted."""
import sys
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace as NS

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kafka_client import (Connection, Security, ConsumerOptions, ProducerSession,
    ConsumerSession, ValidationError, validate_bootstrap, validate_topic,
    parse_partition, encode_message, preview_bytes, read_metadata, AUTO_PARTITION,
    ALL_PARTITIONS, OFFSET_EARLIEST, OFFSET_LATEST, OFFSET_SPECIFIC)


def metadata():
    return NS(brokers={1: NS()}, topics={
        "infra.events": NS(error=None, partitions={0: NS(), 1: NS(), 2: NS()}),
        "__consumer_offsets": NS(error=None, partitions={0: NS()}),
        "not.visible": NS(error="denied", partitions={})})


class FakeMessage:
    def __init__(self, topic="infra.events", partition=2, offset=8, key=b"api", value=b'{"status":"UP"}'):
        self._topic, self._partition, self._offset = topic, partition, offset
        self._key, self._value = key, value
    def topic(self): return self._topic
    def partition(self): return self._partition
    def offset(self): return self._offset
    def key(self): return self._key
    def value(self): return self._value
    def timestamp(self): return 1, 1_767_225_600_000
    def error(self): return None


class FakeProducer:
    def __init__(self, cfg):
        self.cfg, self.sent = cfg, []
        self.timeout = False
        self.metadata_calls = 0
    def list_topics(self, *, timeout):
        self.metadata_calls += 1
        return metadata()
    def produce(self, topic, **kwargs):
        self.sent.append((topic, kwargs))
    def flush(self, timeout):
        if self.timeout: return 1
        topic, kwargs = self.sent[-1]
        kwargs["on_delivery"](None, FakeMessage(topic, kwargs.get("partition", 1), len(self.sent)-1,
            kwargs["key"], kwargs["value"]))
        return 0


class FakeConsumer:
    def __init__(self, cfg):
        self.cfg = cfg
        self.commits, self.assigned, self.subscribed = [], [], []
        self.closed = False
        self.on_assign = None
    def list_topics(self, *, timeout): return metadata()
    def subscribe(self, topics, on_assign, on_revoke):
        self.subscribed, self.on_assign = topics, on_assign
    def assign(self, partitions): self.assigned = partitions
    def get_watermark_offsets(self, tp, timeout): return (3, 10)
    def poll(self, timeout):
        if self.on_assign:
            self.on_assign(self, [NS(partition=0), NS(partition=1)])
            self.on_assign = None
        return FakeMessage()
    def commit(self, *, message, asynchronous):
        self.commits.append((message.offset(), asynchronous))
        return [NS(error=None)]
    def close(self): self.closed = True


class FakeKafka:
    OFFSET_BEGINNING = -2
    OFFSET_END = -1
    KafkaError = NS(_PARTITION_EOF=-191)
    def __init__(self):
        self.producers, self.consumers = [], []
    def Producer(self, cfg):
        p = FakeProducer(cfg); self.producers.append(p); return p
    def Consumer(self, cfg):
        c = FakeConsumer(cfg); self.consumers.append(c); return c
    def TopicPartition(self, topic, partition, offset=None):
        return NS(topic=topic, partition=partition, offset=offset)


class ValidationTests(unittest.TestCase):
    def test_servers(self):
        self.assertEqual(validate_bootstrap("localhost:9092, [::1]:9093"), "localhost:9092,[::1]:9093")
        for value in ("", "http://localhost:9092", "localhost", "localhost:65536", "host:0", "host:9092,"):
            with self.subTest(value=value), self.assertRaises(ValidationError):
                validate_bootstrap(value)
    def test_topic_and_partition(self):
        self.assertEqual(validate_topic(" infra.events "), "infra.events")
        for value in ("__consumer_offsets", "bad topic", ".", ""):
            with self.assertRaises(ValidationError): validate_topic(value)
        self.assertEqual(parse_partition("2"), 2)
        self.assertIsNone(parse_partition(AUTO_PARTITION))
        self.assertIsNone(parse_partition(ALL_PARTITIONS))
        with self.assertRaises(ValidationError): parse_partition("-1")
    def test_json_and_bytes(self):
        self.assertEqual(encode_message("api", '{"n":1}', True), (b"api", b'{"n":1}'))
        self.assertEqual(encode_message("", "hola", False), (None, b"hola"))
        with self.assertRaises(ValidationError): encode_message("", '{"n":NaN}', True)
        with self.assertRaises(ValidationError): encode_message("", "{bad}", True)
        self.assertEqual(preview_bytes(None), "(null)")
        self.assertIn("truncated", preview_bytes(b"X"*70000))
    def test_security_and_redaction(self):
        sec = Security("SASL_SSL", "SCRAM-SHA-512", "user", "s3cr3t")
        cfg = Connection("localhost:9092", "unit", sec).config()
        self.assertFalse(cfg["allow.auto.create.topics"])
        self.assertTrue(cfg["enable.ssl.certificate.verification"])
        self.assertEqual(cfg["ssl.endpoint.identification.algorithm"], "https")
        self.assertEqual(cfg["sasl.mechanism"], "SCRAM-SHA-512")
        self.assertNotIn("s3cr3t", repr(sec))
        self.assertNotIn("s3cr3t", sec.redact("error s3cr3t"))
        with self.assertRaises(ValidationError): Security("SASL_SSL").to_config()
        with self.assertRaises(ValidationError): Security("SSL", certificate="cert.pem").to_config()


class KafkaTests(unittest.TestCase):
    def setUp(self):
        self.k = FakeKafka()
        self.conn = Connection("localhost:9092", "test-instance")
    def test_metadata_does_not_name_topic(self):
        p = self.k.Producer({})
        self.assertEqual(read_metadata(p), {"infra.events": [0,1,2]})
    def test_explicit_and_automatic_produce(self):
        s = ProducerSession(self.k)
        result = s.send(self.conn, "infra.events", 2, b"api", b"one")
        self.assertEqual((result.partition,result.offset,result.status), (2,0,"Acknowledged"))
        p = self.k.producers[0]
        self.assertEqual(p.sent[0][1]["partition"], 2)
        self.assertTrue(p.cfg["enable.idempotence"])
        result = s.send(self.conn, "infra.events", None, b"api", b"two")
        self.assertNotIn("partition", p.sent[1][1])
        self.assertEqual((result.partition,result.offset), (1,1))
        self.assertEqual(len(self.k.producers), 1)
    def test_reject_invalid_target_without_writing(self):
        s = ProducerSession(self.k)
        for topic, partition in [("infra.events",9),("not.created",0)]:
            with self.assertRaises(ValidationError): s.send(self.conn,topic,partition,None,b"test")
        self.assertEqual(self.k.producers[0].sent, [])
    def test_delivery_timeout_does_not_retry(self):
        s = ProducerSession(self.k)
        s.send(self.conn,"infra.events",0,None,b"first")
        self.k.producers[0].timeout = True
        with self.assertRaisesRegex(RuntimeError,"outcome unknown"):
            s.send(self.conn,"infra.events",0,None,b"second")
        self.assertEqual(len(self.k.producers[0].sent),2)
        self.assertIsNone(s.client)
    def run_reader(self, options):
        stop, records, statuses = threading.Event(), [], []
        def record(r): records.append(r); stop.set()
        ConsumerSession(self.k).run(self.conn,options,stop,record,statuses.append)
        c = self.k.consumers[-1]
        self.assertTrue(c.closed)
        self.assertEqual(len(records),1)
        self.assertFalse(c.cfg["enable.auto.commit"])
        self.assertFalse(c.cfg["enable.auto.offset.store"])
        return c, records, statuses
    def test_manual_partition_and_exact_offset(self):
        c, records, _ = self.run_reader(ConsumerOptions("infra.events",2,"unused",OFFSET_SPECIFIC,7))
        self.assertEqual(c.assigned[0].partition,2)
        self.assertEqual(c.assigned[0].offset,7)
        self.assertEqual(c.cfg["group.id"],"test-instance-direct")
        self.assertEqual(c.subscribed,[])
        self.assertEqual(c.commits,[])
        self.assertEqual(records[0].offset,8)
    def test_manual_earliest_latest(self):
        for start, offset in [(OFFSET_EARLIEST,-2),(OFFSET_LATEST,-1)]:
            c,_,_=self.run_reader(ConsumerOptions("infra.events",1,"unused",start))
            self.assertEqual(c.assigned[0].offset,offset)
    def test_group_join_and_no_commit(self):
        c,records,statuses=self.run_reader(ConsumerOptions("infra.events",None,"lab-group"))
        self.assertEqual(c.subscribed,["infra.events"])
        self.assertEqual(c.cfg["group.id"],"lab-group")
        self.assertEqual(c.commits,[])
        self.assertIn("not committed",records[0].status)
        self.assertTrue(any("Assigned partition(s): 0, 1" in s for s in statuses))
    def test_explicit_group_commit(self):
        c, records, statuses = self.run_reader(ConsumerOptions("infra.events",None,"lab-group",commit=True))
        self.assertEqual(c.commits,[(8,False)])
        self.assertTrue(any("Committed next offset 9" in s for s in statuses))
        self.assertIn("commit requested", records[0].status)
    def test_out_of_retention_range_closes(self):
        with self.assertRaisesRegex(ValidationError,"outside retained range"):
            ConsumerSession(self.k).run(self.conn,ConsumerOptions("infra.events",2,"x",OFFSET_SPECIFIC,2),
                threading.Event(),lambda r:True,lambda s:None)
        self.assertTrue(self.k.consumers[-1].closed)
    def test_invalid_consumer_options(self):
        with self.assertRaises(ValidationError): ConsumerOptions("infra.events",None,"").validate()
        with self.assertRaises(ValidationError): ConsumerOptions("infra.events",1,"g",commit=True).validate()
        with self.assertRaises(ValidationError): ConsumerOptions("infra.events",None,"g",OFFSET_SPECIFIC,42).validate()


if __name__ == "__main__":
    unittest.main()
