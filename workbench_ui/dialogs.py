"""Native-style dialogs; accepting an editor changes the draft, never Kafka."""
from PySide6.QtCore import Qt
from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import (QDialog, QVBoxLayout, QHBoxLayout, QFormLayout,
    QLabel, QLineEdit, QCheckBox, QComboBox, QPushButton, QFileDialog, QDialogButtonBox,
    QPlainTextEdit, QMessageBox, QSpinBox)
from kafka_client import Security, ValidationError
from topic_admin import TopicSpec, MAX_PARTITIONS, MAX_REPLICATION_FACTOR
from .session import combo, plain_label

class MessageDialog(QDialog):
    def __init__(self, value, validate, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Edit message value")
        self.resize(690, 460)
        layout=QVBoxLayout(self)
        self.editor=QPlainTextEdit(value)
        self.editor.setAccessibleName("Message value")
        self.editor.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        layout.addWidget(self.editor, 1)
        self.validate=QCheckBox("Validate JSON (uncheck for plain text)"); self.validate.setChecked(validate)
        layout.addWidget(self.validate)
        buttons=QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        use=buttons.addButton("Use message", QDialogButtonBox.ButtonRole.AcceptRole)
        use.setDefault(True)
        buttons.accepted.connect(self.accept); buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        self.editor.setFocus()

class SecurityDialog(QDialog):
    def __init__(self, security, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Connection security")
        self.resize(560, 380)
        self.result_security = security
        layout=QVBoxLayout(self)
        layout.addWidget(plain_label("Use PLAINTEXT only for an authorized isolated lab. TLS verifies certificates and broker hostnames. Credentials remain in this process."))
        form=QFormLayout(); self.fields={}
        for name, label in (
            ("protocol","Protocol"), ("mechanism","SASL mechanism"), ("username","Username"),
            ("password","Password"), ("ca","CA certificate (optional)"),
            ("certificate","Client certificate (optional)"), ("private_key","Private key (optional)"),
            ("key_password","Key password (optional)")):
            if name in ("protocol", "mechanism"):
                items=("PLAINTEXT","SSL","SASL_SSL") if name=="protocol" else ("PLAIN","SCRAM-SHA-256","SCRAM-SHA-512")
                field=combo(items); field.setCurrentText(getattr(security,name))
            else:
                field=QLineEdit(getattr(security,name))
                if name in ("password","key_password"):
                    field.setEchoMode(QLineEdit.EchoMode.Password)
            field.setAccessibleName(label); self.fields[name]=field
            if name in ("ca","certificate","private_key"):
                row=QHBoxLayout(); row.addWidget(field,1)
                browse=QPushButton("Browse…"); browse.clicked.connect(lambda checked=False,n=name:self.choose(n))
                row.addWidget(browse); form.addRow(label,row)
            else:
                form.addRow(label,field)
        layout.addLayout(form)
        buttons=QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.apply); buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    def choose(self, name):
        path,_=QFileDialog.getOpenFileName(self,"Select certificate or key file")
        if path:
            self.fields[name].setText(path)

    def apply(self):
        security=Security(**{name: (field.currentText() if isinstance(field,QComboBox) else field.text())
                            for name,field in self.fields.items()})
        try:
            security.to_config()
            # Paths are validated by the Kafka client on the background worker.
        except Exception as exc:
            QMessageBox.warning(self,"Connection security",security.redact(exc))
            return
        self.result_security=security
        self.accept()

class CreateTopicDialog(QDialog):
    """Gather a draft; the main window separately confirms the cluster write."""
    def __init__(self, connection, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Create Kafka topic")
        self.resize(490, 300)
        self.spec = None
        layout = QVBoxLayout(self)
        layout.addWidget(plain_label("Create a new topic on the selected cluster. Existing topics are not changed."))
        target = plain_label(f"Bootstrap: {connection.bootstrap}\nSecurity: {connection.security.protocol}")
        target.setAccessibleName("Target Kafka cluster")
        layout.addWidget(target)
        form = QFormLayout()
        self.name = QLineEdit()
        self.name.setAccessibleName("Topic name")
        self.name.setMaxLength(249)
        self.name.setPlaceholderText("e.g. partitions.demo")
        self.partition_count = QSpinBox()
        self.partition_count.setAccessibleName("Partition count")
        self.partition_count.setRange(1, MAX_PARTITIONS)
        self.partition_count.setValue(3)
        self.replication_factor = QSpinBox()
        self.replication_factor.setAccessibleName("Replication factor")
        self.replication_factor.setRange(1, MAX_REPLICATION_FACTOR)
        self.replication_factor.setValue(1)
        form.addRow("&Topic name", self.name)
        form.addRow("&Partitions", self.partition_count)
        form.addRow("&Replication factor", self.replication_factor)
        layout.addLayout(form)
        layout.addWidget(plain_label("A single-broker lab requires replication factor 1. The broker may enforce additional limits and permissions."))
        self.error = plain_label()
        self.error.setAccessibleName("Topic validation error")
        layout.addWidget(self.error)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        review = buttons.addButton("Review creation", QDialogButtonBox.ButtonRole.AcceptRole)
        review.setDefault(False)
        review.setAutoDefault(False)
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setDefault(True)
        buttons.accepted.connect(self.review)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        self.name.setFocus()

    def review(self):
        try:
            self.spec = TopicSpec(self.name.text(), self.partition_count.value(),
                                  self.replication_factor.value())
        except ValidationError as exc:
            self.error.setText(str(exc))
            self.name.setFocus()
            return
        self.accept()
