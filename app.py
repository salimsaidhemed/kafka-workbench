#!/usr/bin/env python3
"""Kafka Workbench — Qt desktop entrypoint and main-window coordination."""
from __future__ import annotations

import base64
import subprocess
import sys
import uuid
from PySide6.QtCore import Qt, QTimer, qVersion
from PySide6.QtGui import QAction, QIcon, QKeySequence, QPixmap
from PySide6.QtWidgets import (QApplication, QDialog, QMainWindow, QMessageBox,
    QSplitter, QVBoxLayout, QWidget, QLabel, QPushButton, QHBoxLayout)

from branding import ICON_PNG_BASE64
from kafka_client import (Connection, Security, validate_bootstrap, validate_topic,
                          parse_partition)
from runtime import instance_command
from session_controller import SessionController, EventKind
from version import APP_VERSION
from workbench_ui.session import ConnectionView, SessionView, plain_label
from workbench_ui.records import RecordsView, short
from workbench_ui.dialogs import MessageDialog, SecurityDialog, CreateTopicDialog

APP_NAME = "Kafka Workbench"

def application_icon():
    pixmap=QPixmap()
    pixmap.loadFromData(base64.b64decode(ICON_PNG_BASE64), "PNG")
    return QIcon(pixmap)

def create_application(argv=None):
    existing = QApplication.instance()
    if existing is not None:
        return existing
    app = QApplication(argv if argv is not None else sys.argv)
    app.setApplicationName(APP_NAME)
    app.setApplicationDisplayName(APP_NAME)
    app.setApplicationVersion(APP_VERSION)
    app.setOrganizationName("Kafka Workbench")
    app.setWindowIcon(application_icon())
    # Keep Qt's platform style, palette, native menus/dialogs, accessibility and
    # scale-factor handling. No global stylesheet overrides platform behavior.
    return app

class Workbench(QMainWindow):
    """Connect Qt view components to the GUI-independent session controller."""
    def __init__(self, controller=None):
        super().__init__()
        self.instance = controller.instance if controller is not None else uuid.uuid4().hex[:6]
        self.controller = controller or SessionController(self.instance)
        self.security = Security()
        self.closing = False
        self.setWindowTitle(f"{APP_NAME} {APP_VERSION} · {self.instance}")
        self.setWindowIcon(application_icon())
        self.setMinimumSize(780, 470)
        available = self.screen().availableGeometry()
        self.resize(min(1260, available.width()-30), min(820, available.height()-50))
        central = QWidget(); layout = QVBoxLayout(central)
        layout.setContentsMargins(14, 12, 14, 10); layout.setSpacing(12)
        header = QHBoxLayout()
        logo=QLabel(); logo.setPixmap(self.windowIcon().pixmap(36,36))
        logo.setAccessibleName("Kafka Workbench icon")
        header.addWidget(logo)
        title=QLabel(APP_NAME); font=title.font(); font.setBold(True); font.setPointSize(font.pointSize()+5); title.setFont(font)
        header.addWidget(title)
        header.addStretch()
        instance=plain_label(f"Instance {self.instance}")
        header.addWidget(instance)
        new=QPushButton("New instance"); new.clicked.connect(self.new_instance)
        header.addWidget(new)
        layout.addLayout(header)
        self.connection_view=ConnectionView()
        layout.addWidget(self.connection_view)
        self.session=SessionView(self.instance)
        self.session.setMinimumWidth(295)
        self.records=RecordsView(self.set_status)
        self.records.setMinimumWidth(320)
        self.splitter=QSplitter(Qt.Orientation.Horizontal)
        self.splitter.setChildrenCollapsible(False)
        self.splitter.addWidget(self.session); self.splitter.addWidget(self.records)
        self.splitter.setStretchFactor(0,0); self.splitter.setStretchFactor(1,1)
        self.splitter.setSizes([355, 850])
        layout.addWidget(self.splitter, 1)
        self.setCentralWidget(central)
        self.status_label=plain_label("Ready · enter your cluster bootstrap address or use localhost:9092")
        self.status_label.setAccessibleName("Session status")
        self.statusBar().addWidget(self.status_label, 1)
        self.error_details=QPushButton("Error details…")
        self.error_details.hide()
        self.error_details.clicked.connect(lambda: self.notify("Kafka operation failed",self.last_error,True))
        self.last_error=""
        self.statusBar().addPermanentWidget(self.error_details)
        self.statusBar().addPermanentWidget(QLabel("Local client"))
        self.connection_view.changed.connect(self.invalidate_metadata)
        self.connection_view.security_requested.connect(self.edit_security)
        self.connection_view.metadata_requested.connect(self.load_topics)
        self.connection_view.create_topic_requested.connect(self.create_topic)
        self.session.send_requested.connect(self.send)
        self.session.start_requested.connect(self.start_consumer)
        self.session.stop_requested.connect(self.stop_consumer)
        self.session.edit_requested.connect(self.edit_message)
        self.session.mode_changed.connect(self.sync_actions)
        self.build_menu()
        self.sync_actions()
        self.timer=QTimer(self)
        self.timer.setInterval(45)
        self.timer.timeout.connect(self.drain)
        self.timer.start()

    def build_menu(self):
        menu=self.menuBar().addMenu("&File")
        new=QAction("New instance",self); new.setShortcut(QKeySequence.StandardKey.New)
        new.triggered.connect(self.new_instance); menu.addAction(new)
        self.edit_action=QAction("Edit message…",self)
        self.edit_action.setShortcut(QKeySequence("Ctrl+Shift+E"))
        self.edit_action.triggered.connect(self.edit_message); menu.addAction(self.edit_action)
        menu.addSeparator()
        close=QAction("Close window",self); close.setShortcut(QKeySequence.StandardKey.Close)
        close.triggered.connect(self.close); menu.addAction(close)
        topic_menu=self.menuBar().addMenu("&Topics")
        self.create_action=QAction("Create topic…",self)
        self.create_action.triggered.connect(self.create_topic)
        topic_menu.addAction(self.create_action)
        help_menu=self.menuBar().addMenu("&Help")
        about=QAction("About Kafka Workbench",self)
        about.setMenuRole(QAction.MenuRole.AboutRole)
        about.triggered.connect(lambda: self.notify("About Kafka Workbench",
              f"Kafka Workbench {APP_VERSION}\nQt {qVersion()} · PySide6\nLocal Kafka learning client"))
        help_menu.addAction(about)

    def sync_actions(self):
        if hasattr(self,"edit_action"):
            self.edit_action.setEnabled(self.session.producing and not self.controller.busy and not self.closing)
        if hasattr(self,"create_action"):
            self.create_action.setEnabled(not self.controller.busy and not self.closing)

    def set_status(self, message):
        if not str(message).startswith("Error ·"):
            self.error_details.hide()
            self.last_error=""
        self.status_label.setText(short(str(message), 260))
        self.status_label.setToolTip(short(str(message), 1000))

    def notify(self, title, text, warning=False):
        box=QMessageBox(self)
        box.setWindowTitle(title)
        box.setIcon(QMessageBox.Icon.Warning if warning else QMessageBox.Icon.Information)
        box.setTextFormat(Qt.TextFormat.PlainText)
        box.setText(str(text))
        box.setStandardButtons(QMessageBox.StandardButton.Ok)
        box.exec()

    def confirm(self, title, text):
        box=QMessageBox(self)
        box.setWindowTitle(title); box.setIcon(QMessageBox.Icon.Warning)
        box.setTextFormat(Qt.TextFormat.PlainText); box.setText(text)
        box.setStandardButtons(QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
        box.setDefaultButton(QMessageBox.StandardButton.No)
        box.setEscapeButton(QMessageBox.StandardButton.No)
        return box.exec() == QMessageBox.StandardButton.Yes

    def connection(self):
        c=Connection(validate_bootstrap(self.connection_view.bootstrap.text()),
                     f"kafka-workbench-{self.instance}", self.security)
        c.config()
        return c

    def invalidate_metadata(self):
        self.session.set_metadata({})
        self.connection_view.summary.setText("Connection changed · load topics or enter the topic manually")

    def edit_security(self):
        if self.controller.busy:
            return
        dialog=SecurityDialog(self.security,self)
        if dialog.exec()==QDialog.DialogCode.Accepted:
            self.security=dialog.result_security
            self.connection_view.security.setText(f"Security: {self.security.protocol}")
            self.invalidate_metadata()

    def edit_message(self):
        if self.controller.busy or not self.session.producing:
            return
        dialog=MessageDialog(self.session.payload.toPlainText(),self.session.validate.isChecked(),self)
        if dialog.exec()==QDialog.DialogCode.Accepted:
            self.session.payload.setPlainText(dialog.editor.toPlainText())
            self.session.validate.setChecked(dialog.validate.isChecked())
            self.set_status("Message draft updated · click Send message to publish.")

    def plaintext_allowed(self, connection, action):
        if connection.security.protocol != "PLAINTEXT":
            return True
        if all(s.lower().startswith(("localhost:", "127.0.0.1:", "[::1]:"))
               for s in connection.bootstrap.split(",")):
            return True
        return self.confirm("Unencrypted Kafka connection",
                            f"This non-loopback Kafka connection is unencrypted. Proceed only on an authorized isolated lab network. {action}?")

    def set_busy(self, name):
        self.connection_view.set_busy(bool(name))
        self.session.set_busy(name)
        self.sync_actions()

    def load_topics(self):
        if self.controller.busy:
            return
        try:
            c=self.connection()
        except Exception as exc:
            self.notify(APP_NAME,self.security.redact(exc),True); return
        if not self.plaintext_allowed(c,"Load topic metadata"):
            return
        if self.controller.load_topics(c):
            self.set_busy("metadata")
            self.set_status("Connecting to bootstrap server · requesting topic metadata…")

    def create_topic(self):
        if self.controller.busy or self.closing:
            return
        try:
            connection = self.connection()
        except Exception as exc:
            self.notify(APP_NAME, self.security.redact(exc), True)
            return
        dialog = CreateTopicDialog(connection, self)
        if dialog.exec() != QDialog.DialogCode.Accepted or dialog.spec is None:
            return
        spec = dialog.spec
        if not self.plaintext_allowed(connection, "Create this topic"):
            return
        if not self.confirm("Confirm Kafka topic creation",
                f"Create topic '{spec.name}' on {connection.bootstrap}?\n"
                f"Security: {connection.security.protocol}\n"
                f"Partitions: {spec.partitions}\n"
                f"Replication factor: {spec.replication_factor}\n\n"
                "This changes the selected cluster. Ensure you are authorized. Existing topics will not be modified."):
            return
        if self.controller.create_topic(connection, spec):
            self.set_busy("create_topic")
            self.set_status(f"Creating topic '{spec.name}' · waiting for broker confirmation…")

    def apply_topic_created(self, result):
        metadata = result.metadata
        if metadata is not None:
            self.session.set_metadata(metadata)
            self.connection_view.summary.setText(
                f"Connected · {len(metadata)} visible topic(s) · select or type a topic")
        else:
            self.connection_view.summary.setText("Topic creation confirmed · metadata refresh unavailable")
        if result.ready:
            self.session.select_new_topic(result.spec.name)
            self.set_status(f"Created '{result.spec.name}' · {result.spec.partitions} partitions visible · selected")
        else:
            self.set_status(f"Broker confirmed creation of '{result.spec.name}'; partitions not yet verified. "
                            "Load topics to refresh metadata (do not create again).")

    def send(self):
        if self.controller.busy or not self.session.producing:
            return
        try:
            c=self.connection()
            topic=validate_topic(self.session.topic.currentText())
            part=parse_partition(self.session.partition.currentText())
            key=self.session.key.text()
            value=self.session.payload.toPlainText()
            validate=self.session.validate.isChecked()
        except Exception as exc:
            self.notify(APP_NAME,self.security.redact(exc),True); return
        if not self.plaintext_allowed(c,"Send this message"):
            return
        if self.controller.send(c,topic,part,key,value,validate):
            self.set_busy("send")
            self.set_status(f"Sending message to {topic} · waiting for broker acknowledgment…")

    def start_consumer(self):
        if self.controller.busy or self.session.producing:
            return
        try:
            c=self.connection()
            options=self.session.consumer_options()
        except Exception as exc:
            self.notify(APP_NAME,self.security.redact(exc),True); return
        if options.commit and not self.confirm("Commit offsets",
            f"This will advance offsets for group '{options.group}' on topic '{options.topic}'. Only continue if this is your own lab group."):
            return
        if not self.plaintext_allowed(c,"Start consumer"):
            return
        if self.controller.consume(c,options):
            self.session.assignment.setText("Connecting…")
            self.set_busy("consume")
            self.set_status(f"Starting reader for {options.topic}…")

    def stop_consumer(self):
        if self.controller.busy=="consume":
            self.controller.stop()
            self.session.stop.setEnabled(False)
            self.set_status("Stopping consumer safely…")

    def drain(self):
        for event in self.controller.drain():
            if event.kind==EventKind.RECORD:
                self.records.append(event.value)
            elif event.kind==EventKind.METADATA:
                self.session.set_metadata(event.value)
                self.connection_view.summary.setText(f"Connected · {len(event.value)} visible topic(s) · select or type a topic")
                self.set_status("Topic metadata retrieved. No topics were created or changed.")
            elif event.kind==EventKind.TOPIC_CREATED:
                self.apply_topic_created(event.value)
            elif event.kind==EventKind.STATUS:
                self.set_status(event.value)
            elif event.kind==EventKind.ASSIGNMENT:
                self.set_status(event.value)
                if event.value.startswith(("Assigned","Rebalance","Joining","Direct")):
                    self.session.assignment.setText(event.value)
            elif event.kind==EventKind.ERROR:
                self.set_status("Error · "+event.value)
                if not self.closing:
                    # Non-modal notification: the timer must continue draining.
                    self.last_error=event.value[:4000]
                    self.error_details.show()
                    self.status_label.setToolTip(self.last_error)
            elif event.kind==EventKind.DONE:
                if event.value=="consume":
                    self.session.assignment.setText("Not reading")
                self.set_busy("")
                if self.closing:
                    self.close()
                    return

    def new_instance(self):
        try:
            command,cwd,environment=instance_command()
            subprocess.Popen(command,cwd=cwd,env=environment)
            self.set_status("Started independent instance. Connection secrets are not copied.")
        except OSError:
            self.notify("New instance","Unable to start a new instance.",True)

    def closeEvent(self, event):
        if self.controller.busy=="consume":
            event.ignore()
            if not self.closing:
                self.closing=True
                self.stop_consumer()
                self.set_status("Closing · waiting for consumer to leave cleanly…")
                QTimer.singleShot(15_000,self.force_close)
            return
        if self.controller.busy=="send" and not self.confirm("Message delivery in progress",
                     "Closing now may leave the delivery status unknown. Close anyway?"):
            event.ignore(); return
        if self.controller.busy=="create_topic" and not self.confirm(
                "Topic creation in progress",
                "Closing now may leave the topic creation outcome unknown. Check the cluster before retrying. Close anyway?"):
            event.ignore(); return
        self.controller.close()
        self.timer.stop()
        event.accept()

    def force_close(self):
        if self.closing and not self.controller.shutdown.is_set():
            self.controller.close()
            # Prevent closeEvent from scheduling another wait after the timeout.
            self.controller.busy=""
            self.close()

def smoke_test():
    """Initialize actual Qt platform plugin/widgets and librdkafka; no network."""
    import confluent_kafka
    from confluent_kafka.admin import AdminClient, NewTopic
    assert confluent_kafka.libversion()[0]
    assert AdminClient and NewTopic("workbench-smoke", num_partitions=3, replication_factor=1)
    app=create_application([APP_NAME])
    window=Workbench()
    window.resize(900, 520); window.show()
    app.processEvents()
    assert window.session.payload.height() >= window.session.payload.minimumHeight()
    assert window.session.send.isVisible()
    assert window.connection_view.create_topic.isVisible()
    assert not window.windowIcon().isNull()
    window.close(); app.processEvents()
    return 0

def main():
    if "--smoke-test" in sys.argv or "--smoke-test-gui" in sys.argv:
        return smoke_test()
    app=create_application()
    window=Workbench()
    window.show()
    return app.exec()

if __name__=="__main__":
    sys.exit(main())
