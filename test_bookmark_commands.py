"""Focused checks for add, edit and shared bookmark command items."""
import ast
import importlib
import os
import sys
import types

import sftp_test_support  # noqa: F401


HERE = os.path.dirname(os.path.abspath(__file__))
fman = sys.modules['fman']
fman.DirectoryPaneCommand = type('DirectoryPaneCommand', (), {})
class QuicksearchItem:
    def __init__(self, label, **kwargs):
        self.label = label
        self.kwargs = kwargs


fman.QuicksearchItem = QuicksearchItem
fman.NO = 0
fman.YES = 1

bookmarks_data = {
    'ftp://alias': ('ftp://jane%40example@ftp.example:2222', '/home',
                    'https://files.example'),
}
options_data = {}
passwords = set()
saved_connections = []
dialog_calls = []
alert_results = []
quicksearch_selection = [None]
quicksearch_callbacks = []
alerts = []


def load_json(name, default=None, **_kwargs):
    if name == 'FTP Bookmarks.json':
        return bookmarks_data
    if name == 'FTP Connection Options.json':
        return options_data
    return {} if default is None else default


def save_json(_name):
    pass


def show_quicksearch(items):
    quicksearch_callbacks.append(items)
    selection = quicksearch_selection[0]
    if selection is None:
        return None
    labels = [item.label for item in items('')]
    assert selection in labels, labels
    return (0, selection)


def show_alert(_message, **_kwargs):
    alerts.append((_message, _kwargs))
    return alert_results.pop(0) if alert_results else fman.NO


fman.load_json = load_json
fman.save_json = save_json
fman.show_quicksearch = show_quicksearch
fman.show_alert = show_alert
fman.show_prompt = lambda *_args, **_kwargs: ('', False)

dialog_module = types.ModuleType('ftpclient.bookmark_dialog')


def show_bookmark_dialog(initial, title, has_password):
    dialog_calls.append((initial, title, has_password))
    return dialog_result[0]


dialog_result = [None]
dialog_module.show_bookmark_dialog = show_bookmark_dialog
sys.modules['ftpclient.bookmark_dialog'] = dialog_module

commands = importlib.import_module('ftpclient.bookmark_commands')
settings_module = importlib.import_module('ftpclient.connection_test')
options_module = importlib.import_module('ftpclient.connection_options')
bookmarks_module = importlib.import_module('ftpclient.bookmarks')
commands.save_connection = lambda *args: saved_connections.append(args)


def settings(**overrides):
    values = dict(
        protocol='ftp', host='ftp.example', port=21, user='alice',
        password='secret', remote_path='/folder', name='new-site',
        web_url='https://files.example', save_password=True,
        options=options_module.ConnectionOptions())
    values.update(overrides)
    return settings_module.ConnectionSettings(**values)


class Pane:
    def __init__(self, path):
        self.path = path

    def get_path(self):
        return self.path


def check_shared_bookmark_items():
    quicksearch_callbacks.clear()
    quicksearch_selection[0] = None
    commands.OpenFtpBookmark()()
    commands.RemoveFtpBookmark()()
    commands.EditFtpBookmark()()
    assert quicksearch_callbacks == [commands._bookmark_items] * 3
    assert [item.label for item in commands._bookmark_items('')] == [
        'ftp://alias']


def check_add_defaults_and_overwrite():
    global dialog_result
    dialog_result[0] = settings()
    dialog_calls.clear()
    saved_connections.clear()
    bookmarks_data.pop('ftp://new-site', None)
    command = commands.AddFtpBookmark()
    command.pane = Pane('C:/local')
    command()
    initial, title, has_password = dialog_calls[-1]
    assert title == 'New FTP bookmark'
    assert not has_password
    assert (initial.protocol, initial.port, initial.remote_path) == (
        'ftp', 21, '/')
    assert initial.host == '' and initial.password == ''
    assert alert_results == []
    assert saved_connections == [(dialog_result[0], None)]


def check_add_resolves_current_ftp_path():
    global dialog_result
    dialog_result[0] = None
    command = commands.AddFtpBookmark()
    command.pane = Pane('ftp://alias/subfolder')
    command()
    initial, _, _ = dialog_calls[-1]
    assert (initial.protocol, initial.host, initial.port, initial.user,
            initial.remote_path, initial.password) == (
                'ftp', 'ftp.example', 2222, 'jane@example', '/subfolder', '')


def check_add_overwrite_confirmation():
    global dialog_result
    dialog_result[0] = settings(name='alias')
    saved_connections.clear()
    command = commands.AddFtpBookmark()
    command.pane = Pane('C:/local')
    alert_results[:] = [fman.NO]
    alerts.clear()
    command()
    assert not saved_connections
    message, kwargs = alerts[-1]
    assert 'already exists' in message
    assert kwargs == {'buttons': fman.YES | fman.NO,
                      'default_button': fman.NO}
    alert_results[:] = [fman.YES]
    command()
    assert saved_connections[-1] == (dialog_result[0], None)


def check_edit_loads_and_saves_old_alias():
    global dialog_result
    dialog_result[0] = settings(name='renamed')
    quicksearch_selection[0] = 'ftp://alias'
    commands.has_stored_password = lambda _settings: True
    command = commands.EditFtpBookmark()
    command.pane = Pane('C:/local')
    command()
    initial, title, has_password = dialog_calls[-1]
    assert title == 'Edit FTP bookmark'
    assert has_password
    assert (initial.host, initial.user, initial.remote_path,
            initial.web_url) == (
                'ftp.example', 'jane@example', '/home',
                'https://files.example')
    assert saved_connections[-1] == (dialog_result[0], 'ftp://alias')
    quicksearch_selection[0] = None


def check_edit_overwrite_confirmation():
    bookmarks_data['ftp://other'] = ('ftp://bob@other.example', '/')
    quicksearch_selection[0] = 'ftp://alias'
    command = commands.EditFtpBookmark()
    command.pane = Pane('C:/local')
    alerts.clear()
    saved_connections.clear()

    dialog_result[0] = settings(name='alias')
    command()
    assert not alerts
    assert saved_connections == [(dialog_result[0], 'ftp://alias')]

    saved_connections.clear()
    dialog_result[0] = settings(name='other')
    alert_results[:] = [fman.NO]
    command()
    assert 'already exists' in alerts[-1][0]
    assert not saved_connections

    alert_results[:] = [fman.YES]
    command()
    assert saved_connections == [(dialog_result[0], 'ftp://alias')]
    quicksearch_selection[0] = None
    del bookmarks_data['ftp://other']


def check_commands_are_exported():
    """fman only registers commands found in the package's namespace."""
    init_file = os.path.join(HERE, 'ftpclient', '__init__.py')
    with open(init_file, encoding='utf-8') as stream:
        tree = ast.parse(stream.read())
    exported = {
        alias.asname or alias.name for node in tree.body
        if isinstance(node, ast.ImportFrom) for alias in node.names}
    defined = {
        name for name, value in vars(commands).items()
        if isinstance(value, type)
        and value.__module__ == commands.__name__}
    assert defined <= exported, defined - exported


check_shared_bookmark_items()
check_add_defaults_and_overwrite()
check_add_resolves_current_ftp_path()
check_add_overwrite_confirmation()
check_edit_loads_and_saves_old_alias()
check_edit_overwrite_confirmation()
check_commands_are_exported()
print('FTP bookmark command checks passed')
