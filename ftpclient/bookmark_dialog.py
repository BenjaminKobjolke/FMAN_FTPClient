"""Shared add/edit dialog for FTP, FTPS and SFTP bookmarks."""
import threading

from fman.impl.util.qt.thread import run_in_main_thread
from PyQt5.QtCore import QObject, Qt, pyqtSignal
from PyQt5.QtWidgets import (
    QCheckBox, QComboBox, QDialog, QFileDialog, QFormLayout, QHBoxLayout,
    QLabel, QLineEdit, QPushButton, QSpinBox, QVBoxLayout, QWidget,
)

from .connection_options import (
    MAX_TIMEOUT_SECS, MIN_TIMEOUT_SECS, ConnectionOptions,
)
from .connection_test import ConnectionSettings, test_connection
from .ftp_session import DEFAULT_PORTS
from .import_accounts import ALIAS_UNSAFE_CHARS


PROTOCOLS = ('FTP', 'FTPS', 'SFTP')
PROTOCOL_SCHEMES = {'FTP': 'ftp', 'FTPS': 'ftps', 'SFTP': 'sftp'}
NAME_LABEL = 'Name'
PROTOCOL_LABEL = 'Protocol'
HOST_LABEL = 'Host'
PORT_LABEL = 'Port'
USER_LABEL = 'User'
PASSWORD_LABEL = 'Password'
SAVE_PASSWORD_LABEL = 'Save password'
START_FOLDER_LABEL = 'Start folder'
WEB_URL_LABEL = 'Web URL'
PASSIVE_LABEL = 'Passive mode'
KEY_FILE_LABEL = 'Private key file'
TIMEOUT_LABEL = 'Timeout seconds'
BROWSE_LABEL = 'Browse…'
TEST_LABEL = 'Test'
SAVE_LABEL = 'Save'
CANCEL_LABEL = 'Cancel'
SAVED_PASSWORD_PLACEHOLDER = '(saved)'
NAME_REQUIRED_MESSAGE = 'Enter a bookmark name.'
HOST_REQUIRED_MESSAGE = 'Enter a server host.'


class _ConnectionResult(QObject):
    """Deliver a background connection result safely to the dialog thread."""

    completed = pyqtSignal(str, bool)


class _BookmarkDialog(QDialog):
    def __init__(
        self, initial: ConnectionSettings, title: str,
        has_stored_password: bool,
    ) -> None:
        super().__init__()
        self.setWindowTitle(title)
        self._initial = initial
        self._signals = _ConnectionResult(self)
        self._signals.completed.connect(
            self._on_test_complete, Qt.QueuedConnection)
        self._previous_protocol = initial.protocol
        self._build_form(has_stored_password)

    def _build_form(self, has_stored_password: bool) -> None:
        form = QFormLayout()
        self.name = QLineEdit(self._initial.name)
        self.name.setObjectName('bookmark_name')
        self.protocol = QComboBox()
        self.protocol.setObjectName('bookmark_protocol')
        self.protocol.addItems(PROTOCOLS)
        self.protocol.setCurrentText(
            next(label for label, scheme in PROTOCOL_SCHEMES.items()
                 if scheme == self._initial.protocol))
        self.host = QLineEdit(self._initial.host)
        self.host.setObjectName('bookmark_host')
        self.port = QSpinBox()
        self.port.setObjectName('bookmark_port')
        self.port.setRange(1, 65535)
        self.port.setValue(self._initial.port)
        self.user = QLineEdit(self._initial.user)
        self.user.setObjectName('bookmark_user')
        self.password = QLineEdit(self._initial.password)
        self.password.setObjectName('bookmark_password')
        self.password.setEchoMode(QLineEdit.Password)
        if has_stored_password:
            self.password.setPlaceholderText(SAVED_PASSWORD_PLACEHOLDER)
        self.save_password = QCheckBox()
        self.save_password.setObjectName('bookmark_save_password')
        self.save_password.setChecked(self._initial.save_password)
        self.remote_path = QLineEdit(self._initial.remote_path or '/')
        self.remote_path.setObjectName('bookmark_remote_path')
        self.web_url = QLineEdit(self._initial.web_url)
        self.web_url.setObjectName('bookmark_web_url')
        self.passive = QCheckBox()
        self.passive.setObjectName('bookmark_passive')
        self.passive.setChecked(self._initial.options.passive)
        self.key_file = QLineEdit(self._initial.options.key_file)
        self.key_file.setObjectName('bookmark_key_file')
        self.key_file_browse = QPushButton(BROWSE_LABEL)
        self.key_file_browse.setObjectName('bookmark_key_file_browse')
        self.key_file_browse.clicked.connect(self._browse_key_file)
        key_file_row = QHBoxLayout()
        key_file_row.addWidget(self.key_file)
        key_file_row.addWidget(self.key_file_browse)
        key_file_container = QWidget()
        key_file_container.setLayout(key_file_row)
        self.timeout = QSpinBox()
        self.timeout.setObjectName('bookmark_timeout')
        self.timeout.setRange(MIN_TIMEOUT_SECS, MAX_TIMEOUT_SECS)
        self.timeout.setValue(self._initial.options.timeout)

        form.addRow(NAME_LABEL, self.name)
        form.addRow(PROTOCOL_LABEL, self.protocol)
        form.addRow(HOST_LABEL, self.host)
        form.addRow(PORT_LABEL, self.port)
        form.addRow(USER_LABEL, self.user)
        form.addRow(PASSWORD_LABEL, self.password)
        form.addRow(SAVE_PASSWORD_LABEL, self.save_password)
        form.addRow(START_FOLDER_LABEL, self.remote_path)
        form.addRow(WEB_URL_LABEL, self.web_url)
        form.addRow(PASSIVE_LABEL, self.passive)
        form.addRow(KEY_FILE_LABEL, key_file_container)
        form.addRow(TIMEOUT_LABEL, self.timeout)

        self.status = QLabel()
        self.status.setObjectName('bookmark_status')
        self.test_button = QPushButton(TEST_LABEL)
        self.test_button.setObjectName('bookmark_test_button')
        self.test_button.clicked.connect(self._start_test)
        self.save_button = QPushButton(SAVE_LABEL)
        self.save_button.setObjectName('bookmark_save_button')
        self.save_button.clicked.connect(self._save)
        self.save_button.setDefault(True)
        cancel_button = QPushButton(CANCEL_LABEL)
        cancel_button.clicked.connect(self.reject)
        buttons = QHBoxLayout()
        buttons.addWidget(self.test_button)
        buttons.addWidget(self.save_button)
        buttons.addWidget(cancel_button)
        layout = QVBoxLayout(self)
        layout.addLayout(form)
        layout.addWidget(self.status)
        layout.addLayout(buttons)

        self.protocol.currentTextChanged.connect(self._protocol_changed)
        self._update_protocol_controls()

    def _protocol_changed(self, label: str) -> None:
        old_scheme = self._previous_protocol
        old_default = DEFAULT_PORTS[old_scheme]
        if self.port.value() == old_default:
            self.port.setValue(DEFAULT_PORTS[PROTOCOL_SCHEMES[label]])
        self._previous_protocol = PROTOCOL_SCHEMES[label]
        self._update_protocol_controls()

    def _update_protocol_controls(self) -> None:
        is_sftp = self.protocol.currentText() == 'SFTP'
        self.passive.setEnabled(not is_sftp)
        self.key_file.setEnabled(is_sftp)
        self.key_file_browse.setEnabled(is_sftp)

    def _browse_key_file(self) -> None:
        file_name, _ = QFileDialog.getOpenFileName(
            self, KEY_FILE_LABEL, self.key_file.text())
        if file_name:
            self.key_file.setText(file_name)

    def _settings(self) -> ConnectionSettings:
        protocol = PROTOCOL_SCHEMES[self.protocol.currentText()]
        return ConnectionSettings(
            protocol=protocol,
            host=self.host.text().strip(),
            port=self.port.value(),
            user=self.user.text().strip(),
            password=self.password.text(),
            remote_path=self.remote_path.text().strip() or '/',
            name=self.name.text().strip().translate(ALIAS_UNSAFE_CHARS),
            web_url=self.web_url.text().strip(),
            save_password=self.save_password.isChecked(),
            options=ConnectionOptions(
                passive=self.passive.isChecked(),
                timeout=self.timeout.value(),
                key_file=self.key_file.text().strip()),
        )

    def _save(self) -> None:
        settings = self._settings()
        if not settings.name:
            self.status.setText(NAME_REQUIRED_MESSAGE)
            return
        if not settings.host:
            self.status.setText(HOST_REQUIRED_MESSAGE)
            return
        self.result_settings = settings
        self.accept()

    def _start_test(self) -> None:
        settings = self._settings()
        self.test_button.setEnabled(False)

        def check_connection() -> None:
            try:
                message = test_connection(settings)
                failed = False
            except Exception as error:
                message = str(error).splitlines()[0] or repr(error)
                failed = True
            self._signals.completed.emit(message, failed)

        threading.Thread(
            target=check_connection, name='ftp-bookmark-test',
            daemon=True).start()

    def _on_test_complete(self, message: str, failed: bool) -> None:
        self.status.setText(message)
        self.test_button.setEnabled(True)


@run_in_main_thread
def show_bookmark_dialog(
    initial: ConnectionSettings, title: str,
    has_stored_password: bool,
) -> ConnectionSettings | None:
    """Show a bookmark form, returning its settings or None on cancel."""
    dialog = _BookmarkDialog(initial, title, has_stored_password)
    if dialog.exec_() != QDialog.Accepted:
        return None
    return dialog.result_settings
