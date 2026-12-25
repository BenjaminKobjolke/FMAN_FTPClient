"""Focused import checks with fake fman and reader APIs."""
import importlib
import os
from pathlib import Path
import sys
import tempfile
import types


HERE = os.path.dirname(os.path.abspath(__file__))
bookmarks = {
    'ftp://Folder - site': ['ftp://other@other.example:21', '/old'],
    'ftp://known-duplicate': ['ftp://eve@existing.example:21', '/old'],
}
settings = {}
alerts = []
passwords = []
dialogs = []
dialog_results = []


class DirectoryPaneCommand:
    pass


class QuicksearchItem:
    def __init__(self, label, **kwargs):
        self.label = label
        self.kwargs = kwargs


fman = types.ModuleType('fman')
fman.__path__ = []
fman.DirectoryPaneCommand = DirectoryPaneCommand
fman.QuicksearchItem = QuicksearchItem
fman.load_json = lambda name, default=None, **kwargs: \
    settings if name == 'FTP Settings.json' else bookmarks


def save_json(*args, **kwargs):
    for alias, value in list(bookmarks.items()):
        if isinstance(value, tuple):
            bookmarks[alias] = list(value)


fman.save_json = save_json
fman.show_alert = lambda message, **kwargs: alerts.append(message)
selections = ['WinSCP', 'Import all (5)']


def choose_item(callback):
    choices = list(callback(''))
    selected = selections.pop(0)
    assert any(item.label == selected for item in choices), choices
    if selected.startswith('Import all'):
        assert choices[0].label == selected
    return (0, selected)


def show_file_open_dialog(caption, dir_path, filter_text=''):
    dialogs.append((dir_path, filter_text))
    return dialog_results.pop(0)


fman.show_quicksearch = choose_item
fman.show_file_open_dialog = show_file_open_dialog
fman.url = types.ModuleType('fman.url')
fman.url.as_human_readable = lambda url: \
    url[len('file://'):].replace('/', os.sep) if url.startswith('file://') else url
sys.modules.update({'fman': fman, 'fman.url': fman.url})
package = types.ModuleType('ftpclient')
package.__path__ = [os.path.join(HERE, 'ftpclient')]
sys.modules['ftpclient'] = package


class Account:
    def __init__(self, name, host, user, password, port, protocol,
                 folder='', remote_dir=''):
        self.name = name
        self.host = host
        self.user = user
        self.password = password
        self.port = port
        self.protocol = protocol
        self.folder = folder
        self.remote_dir = remote_dir

    def describe(self):
        return '%s (%s://%s@%s:%d)' % (
            self.name, self.protocol, self.user, self.host, self.port)

    def matches(self, query):
        return query.lower() in self.describe().lower()


accounts = [
    Account('site', 'ftp.example', 'alice', 'ftp-pass', 21, 'ftp',
            folder='Folder', remote_dir='/home'),
    Account('secure', 'ftps.example', 'bob@example', 'ftps-pass', 990,
            'ftps'),
    Account('private', 'sftp.example', 'carol', '', 22, 'sftp'),
    Account('invalid', '', 'nobody', 'bad', 21, 'ftp'),
    Account('duplicate', 'existing.example', 'eve', 'duplicate', 21, 'ftp'),
    Account('dan@nested', 'nested.example', 'dan', 'nested-pass', 21, 'ftp',
            folder='A/B'),
]
sys.path.append(os.path.join(HERE, 'ftpclient', 'vendor-import'))
import ftp_account_readers as reader  # noqa: E402

reader.is_winscp_available = lambda: True
reader.is_filezilla_available = lambda: False
reader.is_nppftp_available = lambda: False
reader.read_winscp = lambda: accounts
reader.read_filezilla = reader.read_nppftp = lambda: []

module = importlib.import_module('ftpclient.import_accounts')
credentials = importlib.import_module('ftpclient.credentials')
credentials.save_password = lambda target, password: passwords.append(
    (target, password))

command = module.ImportFtpAccounts()
command()

assert bookmarks['ftp://Folder - site (2)'] == [
    'ftp://alice@ftp.example:21', '/home']
assert bookmarks['ftps://secure'] == [
    'ftps://bob%40example@ftps.example:990', '/']
assert bookmarks['sftp://private'] == ['sftp://carol@sftp.example:22', '/']
# Aliases are opened as URLs, so their netloc must not contain '/', '@', ...
assert bookmarks['ftp://A - B - dan_nested'] == [
    'ftp://dan@nested.example:21', '/']
assert 'ftp://duplicate' not in bookmarks
assert all('invalid' not in key for key in bookmarks)
assert passwords == [
    ('FMAN_FTPClient:FTP:ftp://alice@ftp.example:21', 'ftp-pass'),
    ('FMAN_FTPClient:FTP:ftps://bob@example@ftps.example:990', 'ftps-pass'),
    ('FMAN_FTPClient:FTP:ftp://dan@nested.example:21', 'nested-pass'),
]
assert any('Skipped 1 duplicate' in message and
           '1 account(s) had no password' in message for message in alerts)
if sys.platform != 'win32':
    assert 'not stored' in alerts[-1]

before_error = dict(bookmarks)
reader.read_winscp = lambda: (_ for _ in ()).throw(ValueError('bad XML'))
selections.append('WinSCP')
command()
assert bookmarks == before_error
assert 'bad XML' in alerts[-1]


class FakePane:
    def __init__(self, path, file_under_cursor=None):
        self.path = path
        self.file_under_cursor = file_under_cursor

    def get_path(self):
        return self.path

    def get_file_under_cursor(self):
        return self.file_under_cursor


def file_url(path):
    return 'file://' + path.as_posix()


def run_deploy_import(pane, *choices):
    reads.clear()
    dialogs.clear()
    alerts.clear()
    selections[:] = ['Deploy tool config', *choices]
    command.pane = pane
    command()


deploy_accounts = [
    Account('live', 'deploy.example', 'frank', 'deploy-pass', 21, 'ftp',
            remote_dir='/first'),
    Account('live-assets', 'deploy.example', 'frank', 'deploy-pass', 21, 'ftp',
            remote_dir='/second'),
]
reads = []


def read_deploy_tool(tool_path, config_path):
    reads.append((tool_path, config_path))
    return deploy_accounts


reader.read_deploy_tool = read_deploy_tool

with tempfile.TemporaryDirectory(prefix='ftp-import-test-') as temp_dir:
    tool = Path(temp_dir, 'deploy tool')
    configs = Path(temp_dir, 'configs')
    folder = configs / 'folder.php'
    tool.mkdir()
    folder.mkdir(parents=True)
    config = configs / 'config_live.PHP'
    example = configs / 'config_live.php.example'
    config.touch()
    example.touch()

    # The setting must name a folder that contains the export script.
    settings['deploy_tool_path'] = str(tool)
    assert 'deploytool' not in command._available_sources()
    (tool / 'export_ftp.php').touch()
    assert command._available_sources()['deploytool'] == 'Deploy tool config'
    for value in (None, '', '  ', 5, [str(tool)]):
        settings['deploy_tool_path'] = value
        assert 'deploytool' not in command._available_sources(), value
    del settings['deploy_tool_path']
    assert 'deploytool' not in command._available_sources()
    # Settings that are not a JSON object must not break the other sources.
    valid_settings = settings
    for settings in ([], None, 'text'):
        assert list(command._available_sources()) == ['winscp'], settings
    settings = valid_settings
    settings['deploy_tool_path'] = str(tool)

    # Every cursor position without a local .php file opens the dialog.
    # Canceling it reads nothing, shows nothing and saves nothing.
    before_cancel = dict(bookmarks)
    local_folder = str(configs)
    for pane, start_folder in (
        (FakePane(file_url(configs), file_url(example)), local_folder),
        (FakePane(file_url(configs), file_url(folder)), local_folder),
        (FakePane(file_url(configs)), local_folder),
        (FakePane('ftp://host.example/www',
                  'ftp://host.example/www/config.php'), ''),
    ):
        dialog_results.append('')
        run_deploy_import(pane)
        assert [str(path) for path, _ in dialogs] == [start_folder], dialogs
        assert '*.php' in dialogs[0][1]
        assert reads == [] and alerts == []
        assert bookmarks == before_cancel

    # A reader error is shown and leaves the bookmarks unchanged.
    def fail_to_read(tool_path, config_path):
        raise RuntimeError('invalid config')

    reader.read_deploy_tool = fail_to_read
    run_deploy_import(FakePane(file_url(configs), file_url(config)))
    assert alerts == [
        'Could not read Deploy tool config accounts: invalid config']
    assert bookmarks == before_cancel
    reader.read_deploy_tool = read_deploy_tool

    # The config under the cursor is read without a dialog. The second entry
    # has the same login, so only the first folder is kept.
    run_deploy_import(
        FakePane(file_url(configs), file_url(config)), 'Import all (2)')
    assert reads == [(tool, config)]
    assert dialogs == []
    assert bookmarks['ftp://live'] == [
        'ftp://frank@deploy.example:21', '/first']
    assert 'ftp://live-assets' not in bookmarks
    assert 'Imported 1 account(s). Skipped 1 duplicate(s)' in alerts[-1]

    # A file picked in the dialog is read as well; its login exists by now.
    dialog_results.append(config.as_posix())
    run_deploy_import(FakePane(file_url(configs)), 'Import all (2)')
    assert reads == [(tool, config)]
    assert 'Imported 0 account(s). Skipped 2 duplicate(s)' in alerts[-1]

print('FTP account import checks passed')
