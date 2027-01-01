"""Native-style dialogs; accepting an editor changes the draft, never Kafka."""
from PySide6.QtCore import Qt
from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import (QDialog, QVBoxLayout, QHBoxLayout, QFormLayout,
    QLabel, QLineEdit, QCheckBox, QComboBox, QPushButton, QFileDialog, QDialogButtonBox,
    QPlainTextEdit, QMessageBox)
from kafka_client import Security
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
