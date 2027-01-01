"""Qt widget regressions. Use native platform in CI, offscreen locally if needed."""
import sys
import time
import unittest
from unittest.mock import Mock, patch
from PySide6.QtCore import QTimer
from PySide6.QtWidgets import QDialog
from app import Workbench, create_application
from kafka_client import Record, AUTO_PARTITION, ALL_PARTITIONS, OFFSET_SPECIFIC
from session_controller import SessionController
from workbench_ui.dialogs import MessageDialog
from workbench_ui.records import DISPLAY_LIMIT

class GUIRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app=create_application(["Kafka Workbench test"])

    def setUp(self):
        self.producer=Mock()
        self.producer.send.return_value=Record("12:00:00","Sent","infra.events",2,0,"test","plain text","Acknowledged")
        self.consumer=Mock()
        self.consumer.run.side_effect=lambda c,opt,stop,on_record,on_status:stop.wait(2)
        self.controller=SessionController("gui-test",self.producer,self.consumer,lambda c:{"infra.events":[0,1,2]})
        self.window=Workbench(self.controller)
        self.window.resize(900,520)
        self.window.show()
        self.app.processEvents()
        self.addCleanup(self.cleanup_window)

    def cleanup_window(self):
        self.controller.close()
        self.controller.busy=""
        self.window.close()
        self.app.processEvents()

    def wait_idle(self):
        deadline=time.monotonic()+3
        while self.controller.busy and time.monotonic()<deadline:
            self.app.processEvents()
            time.sleep(.01)
        self.assertFalse(self.controller.busy)
        self.app.processEvents()

    def test_compact_layout_preserves_editor_and_actions(self):
        session=self.window.session
        session.consumer_mode.setChecked(True); self.app.processEvents()
        self.assertTrue(session.start.isVisible())
        session.producer_mode.setChecked(True); self.app.processEvents()
        self.assertGreaterEqual(session.payload.height(),session.payload.minimumHeight())
        session.scroll.ensureWidgetVisible(session.payload)
        self.app.processEvents()
        self.assertTrue(session.payload.isVisible())
        for button in (session.edit,session.send):
            self.assertTrue(button.isVisible())
            self.assertLessEqual(button.mapTo(self.window,button.rect().bottomRight()).y(),self.window.height())
        session.payload.setPlainText("test")
        self.assertEqual(session.payload.toPlainText(),"test")

    def test_metadata_and_partition_mode(self):
        session=self.window.session
        self.window.load_topics(); self.wait_idle()
        self.assertEqual(session.partition.count(),4)
        self.assertEqual(session.partition.currentText(),AUTO_PARTITION)
        session.consumer_mode.setChecked(True)
        self.assertEqual(session.partition.currentText(),ALL_PARTITIONS)
        session.commit.setChecked(True)
        session.partition.setEditText("2")
        self.assertFalse(session.commit.isChecked())
        self.assertFalse(session.commit.isEnabled())
        session.offset.setCurrentText(OFFSET_SPECIFIC)
        self.assertTrue(session.specific.isVisible())
        session.specific.setText("7")
        opt=session.consumer_options()
        self.assertEqual((opt.partition,opt.specific_offset,opt.commit),(2,7,False))

    def test_gui_send_and_consumer_cancel(self):
        session=self.window.session
        session.partition.setEditText("2")
        session.key.setText("test")
        session.payload.setPlainText("plain text")
        session.validate.setChecked(False)
        self.window.send()
        self.assertFalse(session.send.isEnabled())
        self.wait_idle()
        self.assertEqual(self.window.records.model.rowCount(),1)
        self.assertTrue(session.send.isEnabled())
        self.producer.send.assert_called_once()
        session.consumer_mode.setChecked(True)
        self.window.start_consumer()
        self.assertTrue(session.stop.isEnabled())
        self.window.stop_consumer()
        self.wait_idle()
        self.assertTrue(session.start.isEnabled())

    def test_expanded_editor_applies_without_sending(self):
        session=self.window.session
        def edit(dialog):
            dialog.editor.setPlainText("plain text message")
            dialog.validate.setChecked(False)
            return QDialog.DialogCode.Accepted
        with patch.object(MessageDialog, "exec", new=edit):
            self.window.edit_message()
        self.assertEqual(session.payload.toPlainText(),"plain text message")
        self.assertFalse(session.validate.isChecked())
        self.producer.send.assert_not_called()

    def test_branding_menu_and_read_only_table(self):
        records=self.window.records
        self.assertFalse(self.window.windowIcon().isNull())
        self.assertGreaterEqual(len(self.window.menuBar().actions()),2)
        for i in range(DISPLAY_LIMIT+10):
            records.model.append(Record("12:00:00","Received","demo",i%3,i,"api" if i%2 else "bff","{}", "Received"))
        self.assertEqual(records.model.rowCount(),DISPLAY_LIMIT)
        self.assertEqual(records.model.records[0].offset,10)
        records.search.setText("bff")
        self.assertEqual(records.proxy.rowCount(),DISPLAY_LIMIT//2)
        records.table.selectRow(0)
        self.assertIn("bff",records.inspector.toPlainText())
        records.clear()
        self.assertEqual(records.model.rowCount(),0)

    def test_plaintext_remote_confirmation_blocks_metadata(self):
        self.window.connection_view.bootstrap.setText("broker.example:9092")
        with patch.object(self.window,"confirm",return_value=False) as confirm:
            self.window.load_topics()
        confirm.assert_called_once()
        self.assertFalse(self.controller.busy)

if __name__=="__main__":
    unittest.main()
