"""Connection and session forms. All widgets are owned by the GUI thread."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import uuid
from PySide6.QtCore import Qt, Signal, QSignalBlocker
from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import (QWidget, QVBoxLayout, QHBoxLayout, QLabel,
    QLineEdit, QComboBox, QRadioButton, QButtonGroup, QGroupBox, QPlainTextEdit,
    QCheckBox, QPushButton, QScrollArea, QStackedWidget, QSizePolicy, QFrame)
from kafka_client import (AUTO_PARTITION, ALL_PARTITIONS, OFFSET_EARLIEST, OFFSET_LATEST,
                          OFFSET_SPECIFIC, ConsumerOptions, ValidationError, parse_partition,
                          validate_topic)

def plain_label(text=""):
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.PlainText)
    label.setWordWrap(True)
    return label

def combo(items=(), editable=False):
    box = QComboBox(); box.setEditable(editable)
    if editable:
        box.setInsertPolicy(QComboBox.InsertPolicy.NoInsert)
    box.addItems(list(items))
    box.setSizeAdjustPolicy(QComboBox.SizeAdjustPolicy.AdjustToMinimumContentsLengthWithIcon)
    box.setMinimumContentsLength(12)
    return box

def replace_choices(box, items, current):
    with QSignalBlocker(box):
        box.clear(); box.addItems(list(items))
        if box.isEditable():
            box.setEditText(current)
        else:
            box.setCurrentText(current)

def primary_button(button):
    # A narrowly scoped brand accent, explicit focus and native surrounding UI.
    button.setMinimumHeight(30)
    button.setStyleSheet("""
        QPushButton { background: #21674f; color: white; border: 2px solid #21674f;
                      border-radius: 5px; padding: 5px 12px; font-weight: 600; }
        QPushButton:hover { background: #18533e; border-color: #18533e; }
        QPushButton:pressed { background: #123f30; }
        QPushButton:focus { border-color: #99e2ba; }
        QPushButton:disabled { background: palette(button); color: palette(mid);
                               border-color: palette(mid); }
    """)

def add_field(layout, caption, field):
    title = QLabel(caption); title.setBuddy(field)
    field.setAccessibleName(caption.replace("&", ""))
    layout.addWidget(title); layout.addWidget(field)

class ConnectionView(QGroupBox):
    changed = Signal()
    security_requested = Signal()
    metadata_requested = Signal()
    create_topic_requested = Signal()

    def __init__(self, parent=None):
        super().__init__("Connection", parent)
        layout = QVBoxLayout(self)
        row = QHBoxLayout()
        label = QLabel("&Bootstrap server(s)")
        self.bootstrap = QLineEdit("localhost:9092"); label.setBuddy(self.bootstrap)
        self.bootstrap.setAccessibleName("Bootstrap server(s)")
        self.bootstrap.setPlaceholderText("broker.example:9092")
        self.security = QPushButton("Security: PLAINTEXT")
        self.load = QPushButton("Load topics")
        self.create_topic = QPushButton("Create topic…")
        self.create_topic.setAccessibleName("Create a Kafka topic")
        self.create_topic.setToolTip("Explicitly create a new topic on the configured cluster")
        primary_button(self.load)
        self.load.setToolTip("Discover visible existing topics and partitions without changing the cluster")
        row.addWidget(label); row.addWidget(self.bootstrap, 1)
        row.addWidget(self.security); row.addWidget(self.load); row.addWidget(self.create_topic)
        layout.addLayout(row)
        self.summary = plain_label("Topics not loaded · enter a topic or load metadata")
        layout.addWidget(self.summary)
        self.bootstrap.textChanged.connect(self.changed)
        self.security.clicked.connect(self.security_requested)
        self.load.clicked.connect(self.metadata_requested)
        self.create_topic.clicked.connect(self.create_topic_requested)

    def set_busy(self, busy):
        for field in (self.bootstrap, self.security, self.load, self.create_topic):
            field.setEnabled(not busy)

class SessionView(QWidget):
    send_requested = Signal()
    start_requested = Signal()
    stop_requested = Signal()
    edit_requested = Signal()
    mode_changed = Signal()

    def __init__(self, instance, parent=None):
        super().__init__(parent)
        self.metadata = {}
        self.busy = ""
        self._building = True
        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)
        title = QLabel("Session"); f = title.font(); f.setBold(True); f.setPointSize(f.pointSize()+2); title.setFont(f)
        outer.addWidget(title)
        self.scroll = QScrollArea(); self.scroll.setWidgetResizable(True)
        self.scroll.setFrameShape(QFrame.Shape.NoFrame)
        self.scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        form = QWidget(); layout = QVBoxLayout(form)
        layout.setContentsMargins(0, 2, 8, 8); layout.setSpacing(8)
        row=QHBoxLayout()
        self.producer_mode = QRadioButton("Producer"); self.consumer_mode = QRadioButton("Consumer")
        self.modes = QButtonGroup(self); self.modes.addButton(self.producer_mode); self.modes.addButton(self.consumer_mode)
        self.producer_mode.setChecked(True)
        row.addWidget(self.producer_mode); row.addWidget(self.consumer_mode); row.addStretch()
        layout.addLayout(row)
        self.topic = combo(["infra.events"], True)
        add_field(layout, "&Topic", self.topic)
        self.partition = combo([AUTO_PARTITION], True)
        add_field(layout, "&Partition", self.partition)
        self.partition_hint = plain_label()
        layout.addWidget(self.partition_hint)
        self.panels = QStackedWidget()
        self.producer_panel = QWidget(); p = QVBoxLayout(self.producer_panel)
        p.setContentsMargins(0, 0, 0, 0)
        self.key = QLineEdit("api")
        add_field(p, "Message &key (optional)", self.key)
        name = QLabel("Message &value")
        self.payload = QPlainTextEdit()
        self.payload.setAccessibleName("Message value")
        self.payload.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.payload.setMinimumHeight(155)
        self.payload.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)
        self.payload.setPlaceholderText("Type or paste a message")
        name.setBuddy(self.payload)
        p.addWidget(name)
        controls=QHBoxLayout()
        self.validate = QCheckBox("Validate JSON"); self.validate.setChecked(True)
        self.example=QPushButton("Example"); self.example.clicked.connect(self.sample)
        controls.addWidget(self.validate); controls.addStretch(); controls.addWidget(self.example)
        p.addLayout(controls); p.addWidget(self.payload, 1)
        p.addWidget(plain_label("Uncheck Validate JSON to send plain text."))
        self.panels.addWidget(self.producer_panel)
        self.consumer_panel=QWidget(); c=QVBoxLayout(self.consumer_panel)
        c.setContentsMargins(0,0,0,0)
        self.group=QLineEdit(f"learning-{instance}")
        add_field(c, "&Group ID", self.group)
        self.offset=combo([OFFSET_EARLIEST, OFFSET_LATEST])
        add_field(c, "&Starting position", self.offset)
        self.offset_hint=plain_label()
        c.addWidget(self.offset_hint)
        self.specific=QLineEdit("0")
        self.specific_label=QLabel("Starting offset"); self.specific_label.setBuddy(self.specific)
        self.specific.setAccessibleName("Starting offset")
        c.addWidget(self.specific_label); c.addWidget(self.specific)
        self.commit=QCheckBox("Commit received group offsets")
        c.addWidget(self.commit)
        c.addWidget(plain_label("Unchecked = no offset writes. Only enable commits for your own disposable group."))
        self.assignment=plain_label("Not reading")
        c.addWidget(self.assignment); c.addStretch()
        self.panels.addWidget(self.consumer_panel)
        layout.addWidget(self.panels, 1)
        layout.addStretch()
        self.scroll.setWidget(form); outer.addWidget(self.scroll, 1)
        # Primary controls stay visible even when form content scrolls.
        self.actions=QStackedWidget()
        prod=QWidget(); prod_layout=QVBoxLayout(prod); prod_layout.setContentsMargins(0,0,0,0)
        self.edit=QPushButton("Edit message…"); self.send=QPushButton("Send message")
        primary_button(self.send)
        self.send.setAutoDefault(False); self.send.setDefault(False)
        prod_layout.addWidget(self.edit); prod_layout.addWidget(self.send)
        self.actions.addWidget(prod)
        cons=QWidget(); cons_layout=QHBoxLayout(cons); cons_layout.setContentsMargins(0,0,0,0)
        self.start=QPushButton("Start consumer"); self.stop=QPushButton("Stop"); self.stop.setMinimumHeight(30)
        primary_button(self.start)
        self.start.setAutoDefault(False); self.start.setDefault(False)
        cons_layout.addWidget(self.start, 1); cons_layout.addWidget(self.stop)
        self.actions.addWidget(cons); outer.addWidget(self.actions)
        self.send.clicked.connect(self.send_requested); self.edit.clicked.connect(self.edit_requested)
        self.start.clicked.connect(self.start_requested); self.stop.clicked.connect(self.stop_requested)
        self.producer_mode.toggled.connect(self.update_mode)
        self.topic.currentTextChanged.connect(self.refresh_partitions)
        self.partition.currentTextChanged.connect(self.update_controls)
        self.offset.currentTextChanged.connect(self.update_controls)
        self._building = False
        self.sample(); self.update_mode(); self.set_busy("")

    @property
    def producing(self):
        return self.producer_mode.isChecked()

    def sample(self):
        self.payload.setPlainText(json.dumps({
            "event_id": "lab-" + uuid.uuid4().hex[:8],
            "service": self.key.text() or "api", "status": "UP",
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "latency_ms": 42}, indent=2))

    def set_metadata(self, metadata):
        self.metadata = metadata
        current = self.topic.currentText()
        replace_choices(self.topic, metadata, current)
        self.refresh_partitions()

    def select_new_topic(self, topic):
        self.topic.setEditText(topic)
        self.partition.setEditText(AUTO_PARTITION if self.producing else ALL_PARTITIONS)
        self.refresh_partitions()

    def refresh_partitions(self, *_):
        if self._building:
            return
        sentinel = AUTO_PARTITION if self.producing else ALL_PARTITIONS
        current = self.partition.currentText()
        if current in (AUTO_PARTITION, ALL_PARTITIONS, ""):
            current = sentinel
        replace_choices(self.partition,
                        [sentinel, *map(str, self.metadata.get(self.topic.currentText().strip(), []))],
                        current)
        self.update_controls()

    def update_mode(self, *_):
        if self._building:
            return
        idx = 0 if self.producing else 1
        self.panels.setCurrentIndex(idx); self.actions.setCurrentIndex(idx)
        self.refresh_partitions(); self.scroll.verticalScrollBar().setValue(0)
        self.mode_changed.emit()

    def update_controls(self, *_):
        if self._building:
            return
        direct = self.partition.currentText() not in (AUTO_PARTITION, ALL_PARTITIONS)
        if self.producing:
            self.partition_hint.setText("Automatic routes by key/default partitioner. A number overrides routing.")
        elif direct:
            self.partition_hint.setText("Direct assignment: exactly this partition; no group commits.")
            self.offset_hint.setText("Start at earliest retained, end of log, or an exact offset.")
            self.commit.setChecked(False)
        else:
            self.partition_hint.setText("All partitions: join a group; Kafka assigns work among members.")
            self.offset_hint.setText("Existing committed group offsets take precedence over Earliest or Latest.")
        current = self.offset.currentText()
        if not direct and current == OFFSET_SPECIFIC:
            current = OFFSET_EARLIEST
        replace_choices(self.offset, [OFFSET_EARLIEST, OFFSET_LATEST] + ([OFFSET_SPECIFIC] if direct else []), current)
        enabled = not self.busy
        self.group.setEnabled(enabled and not direct)
        self.commit.setEnabled(enabled and not direct)
        specific = direct and self.offset.currentText() == OFFSET_SPECIFIC
        self.specific.setVisible(specific); self.specific_label.setVisible(specific)
        self.specific.setEnabled(enabled and specific)

    def set_busy(self, name):
        self.busy = name
        enabled = not name
        # The Stop button remains independent of the locked settings.
        for field in (self.producer_mode,self.consumer_mode,self.topic,self.partition,self.key,
                      self.payload,self.validate,self.example,self.group,self.offset,self.specific,self.commit):
            field.setEnabled(enabled)
        self.edit.setEnabled(enabled); self.send.setEnabled(enabled); self.start.setEnabled(enabled)
        self.stop.setEnabled(name == "consume")
        self.update_controls()

    def consumer_options(self):
        part = parse_partition(self.partition.currentText())
        start = self.offset.currentText()
        specific = None
        if start == OFFSET_SPECIFIC:
            if not self.specific.text().strip().isdigit():
                raise ValidationError("Enter a non-negative starting offset.")
            specific = int(self.specific.text().strip())
        options = ConsumerOptions(validate_topic(self.topic.currentText()), part,
                                  self.group.text().strip(), start, specific,
                                  self.commit.isChecked() if part is None else False)
        options.validate()
        return options
