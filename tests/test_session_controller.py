"""Toolkit-independent concurrency, cancellation and send validation."""
import threading
import time
import unittest
from unittest.mock import Mock
from kafka_client import Connection, ConsumerOptions, Record, Security
from session_controller import SessionController, EventKind
from topic_admin import TopicSpec, TopicCreationResult

class ControllerTests(unittest.TestCase):
    def setUp(self):
        self.connection=Connection("localhost:9092","test")
        self.producer=Mock()
        self.producer.send.return_value=Record("12:00:00","Sent","demo",2,4,"api","hello","Acknowledged")
        self.consumer=Mock()
        self.controller=SessionController("test",self.producer,self.consumer,lambda c:{"demo":[0,1,2]})
        self.addCleanup(self.controller.close)

    def finish(self):
        deadline=time.monotonic()+3
        events=[]
        while self.controller.busy and time.monotonic()<deadline:
            events+=self.controller.drain()
            time.sleep(.005)
        events+=self.controller.drain()
        self.assertFalse(self.controller.busy)
        return events

    def test_metadata_and_send_off_main_thread(self):
        main=threading.get_ident()
        ids=[]
        self.controller.metadata_loader=lambda c:(ids.append(threading.get_ident()) or {"demo":[0,1,2]})
        self.assertTrue(self.controller.load_topics(self.connection))
        self.assertFalse(self.controller.send(self.connection,"demo",2,"api","hello",False))
        events=self.finish()
        self.assertNotEqual(ids,[main]); self.assertEqual(len(ids),1)
        self.assertEqual(events[0].kind,EventKind.METADATA)
        self.assertTrue(self.controller.send(self.connection,"demo",2,"api","hello",False))
        events=self.finish()
        self.producer.send.assert_called_once_with(self.connection,"demo",2,b"api",b"hello")
        self.assertEqual(events[0].value.partition,2)
        self.assertEqual(events[-1].kind,EventKind.DONE)

    def test_invalid_json_never_writes(self):
        self.controller.send(self.connection,"demo",None,"api","not JSON",True)
        events=self.finish()
        self.assertIn(EventKind.ERROR,[e.kind for e in events])
        self.producer.send.assert_not_called()

    def test_consumer_cancel_restart_and_no_commit(self):
        options=ConsumerOptions("demo",2,"disposable")
        def run(connection,opt,cancel,on_record,on_status):
            self.assertFalse(opt.commit)
            self.assertEqual(opt.partition,2)
            on_status("Direct reader · partition 2")
            on_record(Record("12:00:00","Received","demo",2,0,"api","hello","Received · not committed"))
            cancel.wait(2)
        self.consumer.run.side_effect=run
        for _ in range(2):
            self.assertTrue(self.controller.consume(self.connection,options))
            self.controller.stop()
            self.finish()
        self.assertEqual(self.consumer.run.call_count,2)

    def test_full_queue_unblocks_on_cancellation(self):
        from queue import Queue
        self.controller.events=Queue(maxsize=1)
        self.controller.post(EventKind.STATUS,"first")
        cancelled=threading.Event()
        result=[]
        thread=threading.Thread(target=lambda:result.append(self.controller.post(EventKind.STATUS,"second",cancelled)))
        thread.start(); cancelled.set(); thread.join(1)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result,[False])

    def test_worker_error_redacts_secret(self):
        def fail():
            raise RuntimeError("error with hidden-password")
        self.controller.start("metadata",fail,Security(password="hidden-password"))
        events=self.finish()
        error=next(e.value for e in events if e.kind==EventKind.ERROR)
        self.assertNotIn("hidden-password",error)
        self.assertIn("[redacted]",error)

    def test_topic_creation_runs_on_worker_and_serializes_operations(self):
        spec = TopicSpec("demo",3,1)
        result = TopicCreationResult(spec,(("demo",(0,1,2)),))
        main = threading.get_ident()
        seen=[]
        def create(connection, request, cancel):
            seen.append((threading.get_ident(), connection, request, cancel))
            return result
        self.controller.topic_creator=create
        self.assertTrue(self.controller.create_topic(self.connection,spec))
        self.assertFalse(self.controller.load_topics(self.connection))
        self.assertFalse(self.controller.create_topic(self.connection,spec))
        events=self.finish()
        self.assertNotEqual(seen[0][0], main)
        self.assertEqual(seen[0][1:3], (self.connection,spec))
        self.assertIs(seen[0][3], self.controller.shutdown)
        self.assertEqual(events[0].kind, EventKind.TOPIC_CREATED)
        self.assertEqual(events[0].value, result)
        self.assertEqual(events[-1].kind, EventKind.DONE)
