"""Focused tests for the shared FTP bookmark settings dialog.

Run: python test_bookmark_dialog.py
"""
import importlib
import os
import sys
import types


os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')
HERE = os.path.dirname(os.path.abspath(__file__))
fman = types.ModuleType('fman')
fman.__path__ = []
fman.DirectoryPaneCommand = type('DirectoryPaneCommand', (), {})
fman.QuicksearchItem = type('QuicksearchItem', (), {})
fman.load_json = lambda name, default=None, **kwargs: default
fman.save_json = lambda *args, **kwargs: None
fman.show_alert = lambda *args, **kwargs: None
fman.show_quicksearch = lambda *args, **kwargs: None
fman.show_file_open_dialog = lambda *args, **kwargs: ''
fman.url = types.ModuleType('fman.url')
fman.url.as_human_readable = lambda url: url
sys.modules.update({'fman': fman, 'fman.url': fman.url})

for name in ('fman.impl', 'fman.impl.util', 'fman.impl.util.qt'):
    package = types.ModuleType(name)
    package.__path__ = []
    sys.modules[name] = package
thread_module = types.ModuleType('fman.impl.util.qt.thread')
thread_module.run_in_main_thread = lambda function: function
sys.modules['fman.impl.util.qt.thread'] = thread_module

package = types.ModuleType('ftpclient')
package.__path__ = [os.path.join(HERE, 'ftpclient')]
sys.modules['ftpclient'] = package

qt_widgets = importlib.import_module('PyQt5.QtWidgets')
qt_core = importlib.import_module('PyQt5.QtCore')
qt_test = importlib.import_module('PyQt5.QtTest')

app = qt_widgets.QApplication.instance() or qt_widgets.QApplication([])
dialog_module = importlib.import_module('ftpclient.bookmark_dialog')
options_module = importlib.import_module('ftpclient.connection_options')
connection_test = importlib.import_module('ftpclient.connection_test')


def _widget(dialog, name, widget_type):
    widget = dialog.findChild(widget_type, name)
    assert widget is not None, 'missing dialog widget %s' % name
    return widget


def _run_dialog(initial, has_stored_password, action):
    def interact_with_dialog():
        dialog = app.activeModalWidget()
        if dialog is None:
            qt_core.QTimer.singleShot(0, interact_with_dialog)
            return
        action(dialog)
        if dialog.isVisible():
            dialog.reject()

    qt_core.QTimer.singleShot(0, interact_with_dialog)
    return dialog_module.show_bookmark_dialog(
        initial, 'Bookmark', has_stored_password)


def test_save_returns_edited_settings_and_keeps_empty_saved_password():
    initial = connection_test.ConnectionSettings(
        'ftp', 'old.example', 21, 'alice', '', '/old', 'old name',
        'https://files.example', True, options_module.ConnectionOptions())

    def edit(dialog):
        _widget(dialog, 'bookmark_name', qt_widgets.QLineEdit).setText('  New/name  ')
        _widget(dialog, 'bookmark_host', qt_widgets.QLineEdit).setText('ftp.example')
        _widget(dialog, 'bookmark_password', qt_widgets.QLineEdit).setText('')
        _widget(dialog, 'bookmark_remote_path', qt_widgets.QLineEdit).setText('/home')
        _widget(dialog, 'bookmark_web_url', qt_widgets.QLineEdit).setText(
            'https://web.example')
        _widget(dialog, 'bookmark_save_password', qt_widgets.QCheckBox).setChecked(True)
        _widget(dialog, 'bookmark_save_button', qt_widgets.QPushButton).click()

    result = _run_dialog(initial, True, edit)
    assert result is not None
    assert result.name == 'New_name'
    assert result.host == 'ftp.example'
    assert result.password == ''
    assert result.save_password is True
    assert result.remote_path == '/home'
    assert result.web_url == 'https://web.example'


def test_protocol_switch_updates_default_port_and_option_controls():
    initial = connection_test.ConnectionSettings(
        'ftp', 'host.example', 21, '', '', '/', 'site', '', True,
        options_module.ConnectionOptions())
    observed = {}

    def inspect(dialog):
        protocol = _widget(dialog, 'bookmark_protocol', qt_widgets.QComboBox)
        port = _widget(dialog, 'bookmark_port', qt_widgets.QSpinBox)
        passive = _widget(dialog, 'bookmark_passive', qt_widgets.QCheckBox)
        key_file = _widget(dialog, 'bookmark_key_file', qt_widgets.QLineEdit)
        key_file_browse = _widget(
            dialog, 'bookmark_key_file_browse', qt_widgets.QPushButton)
        observed['ftp_key_browse_enabled'] = key_file_browse.isEnabled()
        protocol.setCurrentText('SFTP')
        app.processEvents()
        observed['sftp_port'] = port.value()
        observed['sftp_passive_enabled'] = passive.isEnabled()
        observed['sftp_key_enabled'] = key_file.isEnabled()
        observed['sftp_key_browse_enabled'] = key_file_browse.isEnabled()
        port.setValue(2200)
        protocol.setCurrentText('FTPS')
        app.processEvents()
        observed['custom_port'] = port.value()
        observed['ftps_passive_enabled'] = passive.isEnabled()
        observed['ftps_key_browse_enabled'] = key_file_browse.isEnabled()

    _run_dialog(initial, False, inspect)
    assert observed == {
        'sftp_port': 22,
        'sftp_passive_enabled': False,
        'sftp_key_enabled': True,
        'ftp_key_browse_enabled': False,
        'sftp_key_browse_enabled': True,
        'custom_port': 2200,
        'ftps_passive_enabled': True,
        'ftps_key_browse_enabled': False,
    }


def test_test_button_runs_connection_check_and_shows_result():
    initial = connection_test.ConnectionSettings(
        'ftp', 'host.example', 21, '', '', '/', 'site', '', True,
        options_module.ConnectionOptions())
    original_test = dialog_module.test_connection
    calls = []

    def fake_test(settings):
        calls.append(settings)
        return 'Connected. 2 entries in /'

    dialog_module.test_connection = fake_test

    def inspect(dialog):
        button = _widget(dialog, 'bookmark_test_button', qt_widgets.QPushButton)
        button.click()
        for _ in range(100):
            app.processEvents()
            status = dialog.findChild(qt_widgets.QLabel, 'bookmark_status')
            if calls and status.text().startswith('Connected.'):
                break
            import time
            time.sleep(0.01)

    try:
        _run_dialog(initial, False, inspect)
    finally:
        dialog_module.test_connection = original_test
    assert len(calls) == 1
    assert calls[0].host == 'host.example'


def test_enter_in_a_field_saves():
    original_test = dialog_module.test_connection
    original_file_dialog = dialog_module.QFileDialog
    dialog_module.test_connection = lambda _settings: 'Connected.'
    dialog_module.QFileDialog = types.SimpleNamespace(
        getOpenFileName=lambda *_args: ('', ''))

    def press_enter(dialog):
        name = _widget(dialog, 'bookmark_name', qt_widgets.QLineEdit)
        name.setFocus()
        qt_test.QTest.keyClick(name, qt_core.Qt.Key_Return)

    try:
        for protocol, port in (('ftp', 21), ('sftp', 22)):
            initial = connection_test.ConnectionSettings(
                protocol, 'host.example', port, '', '', '/', 'site', '',
                True, options_module.ConnectionOptions())
            assert _run_dialog(initial, False, press_enter) == initial, \
                protocol
    finally:
        dialog_module.test_connection = original_test
        dialog_module.QFileDialog = original_file_dialog


if __name__ == '__main__':
    print('Running bookmark save dialog check', flush=True)
    test_save_returns_edited_settings_and_keeps_empty_saved_password()
    print('Running protocol switch dialog check', flush=True)
    test_protocol_switch_updates_default_port_and_option_controls()
    print('Running connection test dialog check', flush=True)
    test_test_button_runs_connection_check_and_shows_result()
    print('Running Enter key dialog check', flush=True)
    test_enter_in_a_field_saves()
    print('Bookmark dialog checks passed')
