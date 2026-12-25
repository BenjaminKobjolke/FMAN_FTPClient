"""Import saved sites from other FTP tools as FTP bookmarks."""
import os
from pathlib import Path
import sys
from typing import Optional
from urllib.parse import quote

from fman import (
    DirectoryPaneCommand, QuicksearchItem, load_json, show_alert,
    show_file_open_dialog, show_quicksearch,
)
from fman.url import as_human_readable

try:
    import ftp_account_readers
except ImportError:
    sys.path.append(os.path.join(os.path.dirname(__file__), 'vendor-import'))
    import ftp_account_readers
from ftp_account_readers.helpers import unique_name

from . import credentials
from .bookmarks import bookmark_targets, save_bookmark
from .ftp_session import format_base_url


DEPLOY_TOOL_SOURCE = 'deploytool'
SOURCE_LABELS = {
    'winscp': 'WinSCP',
    'filezilla': 'FileZilla',
    'nppftp': 'NppFTP',
    DEPLOY_TOOL_SOURCE: 'Deploy tool config',
}
SUPPORTED_SCHEMES = ('ftp', 'ftps', 'sftp')
LOCAL_SCHEME = 'file://'
DEPLOY_CONFIG_SUFFIX = '.php'
DEPLOY_CONFIG_CAPTION = 'Choose a deploy tool config'
DEPLOY_CONFIG_FILTER = 'Deploy tool configs (*.php)'
NO_SOURCES_MESSAGE = 'No supported FTP account sources are available.'
PASSWORDS_NOT_STORED_MESSAGE = \
    'Passwords were not stored because Windows Credential Manager is unavailable.'
ALIAS_FOLDER_SEPARATOR = ' - '
# Aliases are opened as URLs, so these would split or move the host part.
ALIAS_UNSAFE_CHARS = str.maketrans({char: '_' for char in '/\\@:?#'})


class ImportFtpAccounts(DirectoryPaneCommand):
    """Import accounts from one supported application into FTP bookmarks."""

    command_name = 'import_ftp_accounts'

    def __call__(self):
        sources = self._available_sources()
        if not sources:
            show_alert(NO_SOURCES_MESSAGE)
            return

        result = show_quicksearch(lambda query: self._source_items(sources, query))
        if not result or not result[1]:
            return
        source = next((key for key, label in sources.items()
                       if label == result[1]), None)
        if source is None:
            return

        config_path = None
        if source == DEPLOY_TOOL_SOURCE:
            config_path = self._deploy_config_path()
            if config_path is None:
                return

        try:
            accounts = self._read_source(source, config_path)
        except Exception as error:
            show_alert('Could not read %s accounts: %s' % (
                sources[source], error))
            return

        accounts = [account for account in accounts if self._is_supported(account)]
        if not accounts:
            show_alert('No supported accounts were found in %s.' % sources[source])
            return

        result = show_quicksearch(
            lambda query: self._account_items(accounts, query))
        if not result or not result[1]:
            return
        all_label = 'Import all (%d)' % len(accounts)
        if result[1] == all_label:
            selected = accounts
        else:
            selected = [account for account in accounts
                        if account.describe() == result[1]][:1]
        self._import_accounts(selected)

    @staticmethod
    def _available_sources():
        availability = (
            ('winscp', ftp_account_readers.is_winscp_available),
            ('filezilla', ftp_account_readers.is_filezilla_available),
            ('nppftp', ftp_account_readers.is_nppftp_available),
        )
        sources = {key: SOURCE_LABELS[key]
                   for key, check in availability if check()}
        tool_path = _deploy_tool_path()
        if tool_path and ftp_account_readers.is_deploy_tool_available(tool_path):
            sources[DEPLOY_TOOL_SOURCE] = SOURCE_LABELS[DEPLOY_TOOL_SOURCE]
        return sources

    def _deploy_config_path(self) -> Optional[Path]:
        """Return the config under the cursor or a picked one; None if canceled."""
        url = self.pane.get_file_under_cursor()
        if url and url.startswith(LOCAL_SCHEME) and \
                url.lower().endswith(DEPLOY_CONFIG_SUFFIX):
            path = Path(as_human_readable(url))
            if path.is_file():
                return path
        folder = self.pane.get_path()
        chosen = show_file_open_dialog(
            DEPLOY_CONFIG_CAPTION,
            as_human_readable(folder) if folder.startswith(LOCAL_SCHEME) else '',
            DEPLOY_CONFIG_FILTER)
        return Path(chosen) if chosen else None

    @staticmethod
    def _source_items(sources, query):
        terms = query.lower().split()
        for label in sources.values():
            if all(term in label.lower() for term in terms):
                yield QuicksearchItem(label)

    @staticmethod
    def _read_source(source, config_path):
        if source == DEPLOY_TOOL_SOURCE:
            return ftp_account_readers.read_deploy_tool(
                _deploy_tool_path(), config_path)
        readers = {
            'winscp': ftp_account_readers.read_winscp,
            'filezilla': ftp_account_readers.read_filezilla,
            'nppftp': ftp_account_readers.read_nppftp,
        }
        return readers[source]()

    @staticmethod
    def _is_supported(account):
        scheme = getattr(account.protocol, 'value', account.protocol)
        return bool(account.host and account.host.strip()) and \
            scheme in SUPPORTED_SCHEMES

    @staticmethod
    def _account_items(accounts, query):
        all_label = 'Import all (%d)' % len(accounts)
        if all(term in all_label.lower() for term in query.lower().split()):
            yield QuicksearchItem(all_label)
        for account in accounts:
            if account.matches(query):
                yield QuicksearchItem(account.describe())

    def _import_accounts(self, accounts):
        targets = bookmark_targets()
        imported = 0
        duplicates = 0
        without_password = 0

        for account in accounts:
            scheme = getattr(account.protocol, 'value', account.protocol)
            base_url = format_base_url(
                scheme + '://', account.user, account.host, account.port)
            bookmark_url = format_base_url(
                scheme + '://', quote(account.user, safe=''),
                account.host, account.port)
            if base_url in targets.values() or bookmark_url in targets.values():
                duplicates += 1
                continue

            alias = unique_name(scheme + '://' + _alias_name(account), targets)

            save_bookmark(alias, bookmark_url, account.remote_dir or '/')
            targets[alias] = bookmark_url
            if account.password:
                credentials.save_password(
                    credentials.credential_target(base_url), account.password)
            else:
                without_password += 1
            imported += 1

        summary = ('Imported %d account(s). Skipped %d duplicate(s); '
                   '%d account(s) had no password.' % (
                       imported, duplicates, without_password))
        if sys.platform != 'win32':
            summary += '\n\n' + PASSWORDS_NOT_STORED_MESSAGE
        show_alert(summary)


def _deploy_tool_path() -> Optional[Path]:
    """Return the deploy tool folder from `FTP Settings.json`, if one is set."""
    settings = load_json('FTP Settings.json', default={})
    if not isinstance(settings, dict):
        return None
    value = settings.get('deploy_tool_path')
    return Path(value) if isinstance(value, str) and value.strip() else None


def _alias_name(account) -> str:
    """Return the account's folder path and name as a URL-netloc-safe alias."""
    parts = account.folder.split('/') + [account.name] if account.folder \
        else [account.name]
    return ALIAS_FOLDER_SEPARATOR.join(
        part.translate(ALIAS_UNSAFE_CHARS) for part in parts)
