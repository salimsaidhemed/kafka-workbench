"""Rolling record table and inspector — no Kafka or worker dependencies."""
from __future__ import annotations
import json
from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt, QSortFilterProxyModel
from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import (QWidget, QVBoxLayout, QHBoxLayout, QLabel, QPushButton,
    QLineEdit, QTableView, QHeaderView, QSplitter, QPlainTextEdit, QCheckBox, QAbstractItemView,
    QApplication)
from kafka_client import Record

DISPLAY_LIMIT = 500
COLUMNS = ("Time", "Type", "Topic", "Partition", "Offset", "Key", "Message", "Result")

def short(value: str, length: int) -> str:
    value = value.replace("\n", " ↵ ").replace("\r", "")
    return value if len(value) <= length else value[:length-1] + "…"

class RecordsModel(QAbstractTableModel):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.records: list[Record] = []
        self.sent = self.received = 0

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.records)

    def columnCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(COLUMNS)

    def headerData(self, section, orientation, role=Qt.ItemDataRole.DisplayRole):
        if role == Qt.ItemDataRole.DisplayRole and orientation == Qt.Orientation.Horizontal:
            return COLUMNS[section] if 0 <= section < len(COLUMNS) else None
        return None

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid() or not 0 <= index.row() < len(self.records):
            return None
        r = self.records[index.row()]
        if role == Qt.ItemDataRole.DisplayRole:
            return (r.time, r.direction, r.topic, str(r.partition), str(r.offset),
                    short(r.key, 100), short(r.value, 180), r.status)[index.column()]
        if role == Qt.ItemDataRole.TextAlignmentRole and index.column() in (3, 4):
            return int(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        return None

    def append(self, record: Record):
        if len(self.records) >= DISPLAY_LIMIT:
            self.beginRemoveRows(QModelIndex(), 0, 0)
            self.records.pop(0)
            self.endRemoveRows()
        row = len(self.records)
        self.beginInsertRows(QModelIndex(), row, row)
        self.records.append(record)
        self.endInsertRows()
        if record.direction == "Sent":
            self.sent += 1
        else:
            self.received += 1

    def clear(self):
        self.beginResetModel()
        self.records.clear()
        self.sent = self.received = 0
        self.endResetModel()

class RecordsView(QWidget):
    def __init__(self, set_status, parent=None):
        super().__init__(parent)
        self.set_status = set_status
        self.model = RecordsModel(self)
        self.proxy = QSortFilterProxyModel(self)
        self.proxy.setSourceModel(self.model)
        self.proxy.setFilterKeyColumn(-1)
        self.proxy.setFilterCaseSensitivity(Qt.CaseSensitivity.CaseInsensitive)
        outer = QVBoxLayout(self)
        outer.setContentsMargins(0, 0, 0, 0)
        header = QHBoxLayout()
        heading = QLabel("Event stream")
        font = heading.font(); font.setBold(True); font.setPointSize(font.pointSize()+2); heading.setFont(font)
        self.count = QLabel("0 sent · 0 received")
        header.addWidget(heading); header.addWidget(self.count); header.addStretch()
        clear = QPushButton("Clear display"); clear.clicked.connect(self.clear)
        header.addWidget(clear)
        outer.addLayout(header)
        self.search = QLineEdit()
        self.search.setPlaceholderText("Filter displayed records by topic, key, partition or message…")
        self.search.setAccessibleName("Filter displayed records")
        self.search.setClearButtonEnabled(True)
        self.search.textChanged.connect(self.proxy.setFilterFixedString)
        outer.addWidget(self.search)
        split = QSplitter(Qt.Orientation.Vertical)
        self.table = QTableView()
        self.table.setModel(self.proxy)
        self.table.setAccessibleName("Kafka event stream")
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setAlternatingRowColors(True)
        self.table.setSortingEnabled(False)  # Arrival order, not a global Kafka order.
        self.table.verticalHeader().hide()
        hh = self.table.horizontalHeader()
        hh.setSectionResizeMode(QHeaderView.ResizeMode.Interactive)
        hh.setStretchLastSection(True)
        for col, width in enumerate((77, 80, 105, 78, 76, 100, 220, 180)):
            self.table.setColumnWidth(col, width)
        self.table.selectionModel().selectionChanged.connect(self.render)
        split.addWidget(self.table)
        detail = QWidget()
        layout = QVBoxLayout(detail); layout.setContentsMargins(0, 8, 0, 0)
        line = QHBoxLayout()
        label = QLabel("Message inspector"); f=label.font(); f.setBold(True); label.setFont(f)
        line.addWidget(label); line.addStretch()
        self.pretty = QCheckBox("Pretty JSON"); self.pretty.setChecked(True)
        self.pretty.toggled.connect(self.render)
        self.copy = QPushButton("Copy payload"); self.copy.clicked.connect(self.copy_payload)
        line.addWidget(self.pretty); line.addWidget(self.copy)
        layout.addLayout(line)
        self.detail_title = QLabel("Select a record to inspect its key and payload")
        self.detail_title.setWordWrap(True)
        self.detail_title.setTextFormat(Qt.TextFormat.PlainText)
        layout.addWidget(self.detail_title)
        self.inspector = QPlainTextEdit()
        self.inspector.setReadOnly(True); self.inspector.setAccessibleName("Selected message details")
        self.inspector.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        layout.addWidget(self.inspector, 1)
        split.addWidget(detail); split.setChildrenCollapsible(False)
        split.setStretchFactor(0, 3); split.setStretchFactor(1, 2)
        split.setSizes([320, 220])
        outer.addWidget(split, 1)
        hint=QLabel("Latest 500 local records · display order is arrival order, not global Kafka order.")
        hint.setWordWrap(True); outer.addWidget(hint)
        self.copy.setEnabled(False)

    def selected_record(self):
        selection = self.table.selectionModel().selectedRows()
        if not selection:
            return None
        source = self.proxy.mapToSource(selection[0])
        return self.model.records[source.row()] if source.isValid() else None

    def append(self, record):
        at_bottom = self.table.verticalScrollBar().value() >= self.table.verticalScrollBar().maximum()
        self.model.append(record)
        self.count.setText(f"{self.model.sent:,} sent · {self.model.received:,} received")
        if not self.selected_record() and self.proxy.rowCount():
            self.table.selectRow(self.proxy.rowCount()-1)
        if at_bottom:
            self.table.scrollToBottom()

    def clear(self):
        self.model.clear()
        self.count.setText("0 sent · 0 received")
        self.render()

    def render(self, *_):
        record = self.selected_record()
        self.copy.setEnabled(record is not None)
        if record is None:
            self.detail_title.setText("Select a record to inspect its key and payload")
            self.inspector.clear()
            return
        self.detail_title.setText(f"{record.direction} · {record.topic} · partition {record.partition} · offset {record.offset} · {record.status}")
        value = record.value
        if self.pretty.isChecked():
            try:
                value = json.dumps(json.loads(value), indent=2, ensure_ascii=False)
            except (ValueError, TypeError, RecursionError):
                pass
        self.inspector.setPlainText(f"Key: {record.key}\n\nValue:\n{value}")

    def copy_payload(self):
        record = self.selected_record()
        if record:
            QApplication.clipboard().setText(record.value)
            self.set_status("Message payload copied (preview if truncated).")
