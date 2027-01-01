"""Offline tests for the explicit topic creation transport."""
from concurrent.futures import Future, TimeoutError
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call

import confluent_kafka as kafka
from confluent_kafka.admin import NewTopic
from kafka_client import Connection, Security, ValidationError
from topic_admin import (
    TopicSpec, create_topic, TopicAlreadyExists, TopicCreationRejected,
    TopicCreationUnknown, METADATA_TIMEOUT, OPERATION_TIMEOUT, REQUEST_TIMEOUT,
)

def metadata(topics=None, brokers=1):
    return SimpleNamespace(
        brokers={i: object() for i in range(brokers)},
        topics={name: SimpleNamespace(error=None, partitions={i: object() for i in ids})
                for name, ids in (topics or {}).items()})

def completed(exception=None):
    future = Future()
    if exception is None:
        future.set_result(None)
    else:
        future.set_exception(exception)
    return future

def kafka_error(code, message="broker response"):
    return kafka.KafkaException(kafka.KafkaError(code, message))

class TopicAdminTests(unittest.TestCase):
    def setUp(self):
        self.connection = Connection("localhost:9092", "admin-test")
        self.spec = TopicSpec("partitions.demo", 3, 1)
        self.client = Mock()
        self.admin = SimpleNamespace(AdminClient=Mock(return_value=self.client), NewTopic=Mock(wraps=NewTopic))
        self.client.list_topics.side_effect = [metadata(), metadata({"partitions.demo": [0,1,2], "__internal": [0]})]
        self.client.create_topics.return_value = {"partitions.demo": completed()}

    def create(self, spec=None, cancel=None, connection=None):
        return create_topic(connection or self.connection, spec or self.spec, cancel, kafka=kafka, admin=self.admin)

    def test_validate_name_and_counts(self):
        self.assertEqual(TopicSpec(" demo ").name, "demo")
        for options in [("",3,1), ("__internal",3,1), ("invalid name",3,1),
                        (".",3,1), ("demo",0,1), ("demo",3,0),
                        ("demo",10001,1), ("demo",3,32768), ("demo",True,1),
                        ("demo",3,1.5), (None,3,1)]:
            with self.subTest(options=options), self.assertRaises(ValidationError):
                TopicSpec(*options)

    def test_create_once_and_read_cluster_metadata_only(self):
        result = self.create()
        self.assertTrue(result.ready)
        self.assertEqual(result.metadata, {"partitions.demo": [0,1,2]})
        self.assertEqual(self.client.list_topics.call_args_list, [call(timeout=METADATA_TIMEOUT)]*2)
        self.admin.NewTopic.assert_called_once_with("partitions.demo", num_partitions=3, replication_factor=1)
        self.client.create_topics.assert_called_once()
        args, kwargs = self.client.create_topics.call_args
        self.assertEqual(len(args[0]), 1)
        self.assertEqual(kwargs, {"operation_timeout": OPERATION_TIMEOUT, "request_timeout": REQUEST_TIMEOUT, "validate_only": False})
        self.assertFalse(self.admin.AdminClient.call_args.args[0]["allow.auto.create.topics"])

    def test_admin_preserves_tls_and_security_configuration(self):
        sec = Security(protocol="SASL_SSL", username="lab", password="do-not-print")
        self.create(connection=Connection("localhost:9093", "admin-test", sec))
        config = self.admin.AdminClient.call_args.args[0]
        self.assertTrue(config["enable.ssl.certificate.verification"])
        self.assertEqual(config["ssl.endpoint.identification.algorithm"], "https")
        self.assertEqual(config["sasl.password"], "do-not-print")

    def test_duplicate_visible_topic_is_not_submitted(self):
        self.client.list_topics.side_effect = [metadata({"partitions.demo":[0]})]
        with self.assertRaises(TopicAlreadyExists):
            self.create()
        self.client.create_topics.assert_not_called()

    def test_duplicate_reported_by_broker_is_not_retried(self):
        self.client.create_topics.return_value = {"partitions.demo": completed(kafka_error(kafka.KafkaError.TOPIC_ALREADY_EXISTS))}
        with self.assertRaises(TopicAlreadyExists):
            self.create()
        self.client.create_topics.assert_called_once()
        self.client.list_topics.assert_called_once()

    def test_replication_factor_exceeds_reported_brokers(self):
        with self.assertRaisesRegex(TopicCreationRejected, "1 broker"):
            self.create(TopicSpec(self.spec.name, 3, 2))
        self.client.create_topics.assert_not_called()

    def test_preflight_failure_reports_no_request(self):
        self.client.list_topics.side_effect = TimeoutError("metadata timeout")
        with self.assertRaisesRegex(TopicCreationRejected, "no create request was sent"):
            self.create()
        self.client.create_topics.assert_not_called()

    def test_no_brokers_preflight(self):
        self.client.list_topics.side_effect = [metadata(brokers=0)]
        with self.assertRaises(TopicCreationRejected):
            self.create()
        self.client.create_topics.assert_not_called()

    def test_explicit_rejections_report_error_and_redact(self):
        for code in (kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED, kafka.KafkaError.INVALID_REPLICATION_FACTOR,
                     kafka.KafkaError.INVALID_PARTITIONS, kafka.KafkaError.TOPIC_EXCEPTION,
                     kafka.KafkaError.POLICY_VIOLATION):
            with self.subTest(code=code):
                self.client.reset_mock()
                self.client.list_topics.side_effect = [metadata()]
                self.client.create_topics.return_value = {"partitions.demo": completed(kafka_error(code, "secret-key"))}
                sec = Security(password="secret-key")
                with self.assertRaises(TopicCreationRejected) as caught:
                    self.create(connection=Connection("localhost:9092", "admin-test", sec))
                self.assertNotIn("secret-key", str(caught.exception))
                self.client.create_topics.assert_called_once()

    def test_timeout_and_transport_errors_are_unknown_and_not_retried(self):
        for error in (TimeoutError("future timeout"), kafka_error(kafka.KafkaError.REQUEST_TIMED_OUT),
                      kafka_error(kafka.KafkaError._TRANSPORT), RuntimeError("unexpected")):
            with self.subTest(error=type(error)):
                self.client.reset_mock()
                self.client.list_topics.side_effect = [metadata()]
                self.client.create_topics.return_value = {"partitions.demo": completed(error)}
                with self.assertRaisesRegex(TopicCreationUnknown, "Load topics"):
                    self.create()
                self.client.create_topics.assert_called_once()

    def test_future_wait_has_explicit_timeout(self):
        future=Mock()
        future.result.side_effect=TimeoutError("future timeout")
        self.client.create_topics.return_value={"partitions.demo":future}
        with self.assertRaises(TopicCreationUnknown):
            self.create()
        self.assertEqual(future.result.call_args.kwargs["timeout"], REQUEST_TIMEOUT+2)

    def test_created_but_metadata_not_yet_visible(self):
        self.client.list_topics.side_effect = [metadata(), metadata({"other":[0]})]
        result = self.create()
        self.assertFalse(result.ready)
        self.assertEqual(result.metadata, {"other":[0]})
        self.client.create_topics.assert_called_once()

    def test_created_but_refresh_fails_is_still_confirmed(self):
        self.client.list_topics.side_effect = [metadata(), TimeoutError("refresh timeout")]
        result = self.create()
        self.assertFalse(result.ready)
        self.assertIsNone(result.metadata)
        self.client.create_topics.assert_called_once()

    def test_cancel_before_dispatch(self):
        cancel = Event(); cancel.set()
        with self.assertRaisesRegex(TopicCreationRejected, "canceled"):
            self.create(cancel=cancel)
        self.admin.AdminClient.assert_not_called()

    def test_cancel_during_preflight_prevents_write(self):
        cancel = Event()
        def preflight(**_):
            cancel.set()
            return metadata()
        self.client.list_topics.side_effect = preflight
        with self.assertRaisesRegex(TopicCreationRejected, "canceled"):
            self.create(cancel=cancel)
        self.client.create_topics.assert_not_called()

    def test_close_after_dispatch_does_not_retry_or_refresh(self):
        cancel = Event()
        def dispatch(*_, **__):
            cancel.set()
            return {"partitions.demo": completed()}
        self.client.create_topics.side_effect = dispatch
        result = self.create(cancel=cancel)
        self.assertIsNone(result.metadata)
        self.client.create_topics.assert_called_once()
        self.client.list_topics.assert_called_once()
