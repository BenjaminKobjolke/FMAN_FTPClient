"""Focused persistence checks for bookmark connection settings."""
import importlib
import os

import sftp_test_support


HERE = os.path.dirname(os.path.abspath(__file__))
settings_store = {}
password_store = {}


def load_json(name, default=None, save_on_quit=False):
    return settings_store.setdefault(name, default if default is not None else {})


def save_json(name):
    if name == 'FTP Bookmarks.json':
        for alias, value in list(settings_store[name].items()):
            if isinstance(value, tuple):
                settings_store[name][alias] = list(value)
    return None


fman = sftp_test_support.fman
fman.load_json = load_json
fman.save_json = save_json

bookmarks = importlib.import_module('ftpclient.bookmarks')
connection_options = importlib.import_module('ftpclient.connection_options')
connection_test = importlib.import_module('ftpclient.connection_test')
credentials = importlib.import_module('ftpclient.credentials')

credentials.save_password = lambda target, password: password_store.__setitem__(
    target, password)
credentials.read_password = lambda target: password_store.get(target)
credentials.delete_password = lambda target: password_store.pop(target, None)

ConnectionOptions = connection_options.ConnectionOptions
ConnectionSettings = connection_test.ConnectionSettings


def _settings(name='Site', password='secret', save_password=True, web_url=''):
    return ConnectionSettings(
        protocol='ftp',
        host='ftp.example.com',
        port=21,
        user='alice',
        password=password,
        remote_path='/home/alice',
        name=name,
        web_url=web_url,
        save_password=save_password,
        options=ConnectionOptions(passive=False, timeout=45),
    )


def _reset():
    settings_store.clear()
    password_store.clear()


def test_save_bookmark_preserves_web_url_when_omitted():
    bookmarks.save_bookmark(
        'ftp://Site', 'ftp://alice@ftp.example.com:21', '/home',
        'https://files.example.com')

    bookmarks.save_bookmark(
        'ftp://Site', 'ftp://alice@ftp.example.com:21', '/new-home')

    assert settings_store[bookmarks.BOOKMARKS_FILE]['ftp://Site'] == [
        'ftp://alice@ftp.example.com:21', '/new-home',
        'https://files.example.com']


def test_save_connection_stores_password_free_url_and_credential():
    _reset()
    entered = _settings(web_url='https://files.example.com')

    bookmarks.save_connection(entered, None)

    assert settings_store[bookmarks.BOOKMARKS_FILE][entered.alias()] == [
        entered.bookmark_url(), entered.remote_path, entered.web_url]
    target = credentials.credential_target(entered.base_url())
    assert password_store[target] == 'secret'


def test_settings_round_trip_and_rename_keep_web_url():
    _reset()
    entered = _settings(web_url='https://files.example.com')
    bookmarks.save_connection(entered, None)

    restored = bookmarks.settings_from_bookmark(entered.alias())
    assert restored.password == ''
    assert restored.options == entered.options
    assert restored.web_url == entered.web_url
    assert restored.remote_path == entered.remote_path
    assert bookmarks.has_stored_password(restored)

    renamed = _settings(name='Renamed', password='', web_url=restored.web_url)
    bookmarks.save_connection(renamed, entered.alias())

    saved = settings_store[bookmarks.BOOKMARKS_FILE]
    assert entered.alias() not in saved
    assert saved[renamed.alias()][2] == 'https://files.example.com'


def test_empty_password_edit_retains_stored_credential():
    _reset()
    entered = _settings()
    bookmarks.save_connection(entered, None)
    edited = _settings(password='')

    bookmarks.save_connection(edited, edited.alias())

    assert password_store[credentials.credential_target(edited.base_url())] == \
        'secret'


def test_unchecked_password_save_deletes_stored_credential():
    _reset()
    entered = _settings()
    bookmarks.save_connection(entered, None)
    edited = _settings(password='', save_password=False)

    bookmarks.save_connection(edited, edited.alias())

    assert credentials.credential_target(edited.base_url()) not in password_store


test_save_bookmark_preserves_web_url_when_omitted()
test_save_connection_stores_password_free_url_and_credential()
test_settings_round_trip_and_rename_keep_web_url()
test_empty_password_edit_retains_stored_credential()
test_unchecked_password_save_deletes_stored_credential()
print('Bookmark persistence checks passed')
