"""Commands for opening, adding, editing and removing FTP bookmarks."""
from urllib.parse import unquote, urlparse

from fman import (
    DirectoryPaneCommand, NO, YES, load_json, save_json, show_alert,
    show_quicksearch,
)

from .bookmarks import (
    has_stored_password, resolve_bookmark, save_connection,
    settings_from_bookmark,
)
from .command_utils import goto_ftp, matching_items
from .connection_options import ConnectionOptions, load_options
from .connection_test import ConnectionSettings
from .connections import is_ftp
from .ftp_session import DEFAULT_PORTS, format_base_url


BOOKMARKS_FILE = 'FTP Bookmarks.json'
NEW_BOOKMARK_TITLE = 'New FTP bookmark'
EDIT_BOOKMARK_TITLE = 'Edit FTP bookmark'
OVERWRITE_BOOKMARK_MESSAGE = 'A bookmark with this name already exists. Overwrite it?'
DEFAULT_BOOKMARK_PROTOCOL = 'ftp'
DEFAULT_BOOKMARK_PORT = 21


def _bookmark_items(query):
    """Yield matching bookmark names for commands that select one."""
    bookmarks = load_json(BOOKMARKS_FILE, default={})
    yield from matching_items(sorted(bookmarks.keys()), query.lower())


def _may_save_as(alias):
    """Ask before replacing another bookmark that already has this alias."""
    if alias not in load_json(BOOKMARKS_FILE, default={}):
        return True
    return show_alert(
        OVERWRITE_BOOKMARK_MESSAGE,
        buttons=YES | NO,
        default_button=NO,
    ) == YES


class OpenFtpBookmark(DirectoryPaneCommand):
    def __call__(self):
        result = show_quicksearch(_bookmark_items)
        if result and result[1]:
            bookmarks = load_json(BOOKMARKS_FILE, default={})
            bookmark = bookmarks[result[1]]
            url = urlparse(result[1])._replace(path=bookmark[1]).geturl()
            goto_ftp(self.pane, url)


class AddFtpBookmark(DirectoryPaneCommand):
    def __call__(self):
        from .bookmark_dialog import show_bookmark_dialog

        initial = self._initial_settings(self.pane.get_path())
        result = show_bookmark_dialog(initial, NEW_BOOKMARK_TITLE, False)
        if result is not None and _may_save_as(result.alias()):
            save_connection(result, None)

    @staticmethod
    def _initial_settings(path):
        if not is_ftp(path):
            return ConnectionSettings(
                protocol=DEFAULT_BOOKMARK_PROTOCOL,
                host='',
                port=DEFAULT_BOOKMARK_PORT,
                user='',
                password='',
                remote_path='/',
                name='',
                web_url='',
                save_password=True,
                options=ConnectionOptions(),
            )

        parsed = resolve_bookmark(path)
        protocol = parsed.scheme
        user = unquote(parsed.username or '')
        host = parsed.hostname or ''
        port = parsed.port or DEFAULT_PORTS.get(protocol, DEFAULT_BOOKMARK_PORT)
        base_url = format_base_url(protocol + '://', user, host, port)
        return ConnectionSettings(
            protocol=protocol,
            host=host,
            port=port,
            user=user,
            password='',
            remote_path=parsed.path or '/',
            name=host,
            web_url='',
            save_password=True,
            options=load_options(base_url),
        )


class EditFtpBookmark(DirectoryPaneCommand):
    command_name = 'edit_ftp_bookmark'

    def __call__(self):
        from .bookmark_dialog import show_bookmark_dialog

        result = show_quicksearch(_bookmark_items)
        if not result or not result[1]:
            return

        old_alias = result[1]
        settings = settings_from_bookmark(old_alias)
        updated = show_bookmark_dialog(
            settings, EDIT_BOOKMARK_TITLE, has_stored_password(settings))
        if updated is None:
            return
        new_alias = updated.alias()
        if new_alias == old_alias or _may_save_as(new_alias):
            save_connection(updated, old_alias)


class RemoveFtpBookmark(DirectoryPaneCommand):
    def __call__(self):
        result = show_quicksearch(_bookmark_items)
        if result and result[1]:
            choice = show_alert(
                'Are you sure you want to delete "%s"' % (result[1],),
                buttons=YES | NO,
                default_button=NO,
            )
            if choice == YES:
                bookmarks = load_json(
                    BOOKMARKS_FILE, default={}, save_on_quit=True)
                bookmarks.pop(result[1], None)
                save_json(BOOKMARKS_FILE)


class OpenFtpHistory(DirectoryPaneCommand):
    def __call__(self):
        result = show_quicksearch(self._get_items)
        if result and result[1]:
            goto_ftp(self.pane, result[1])

    def _get_items(self, query):
        bookmarks = load_json('FTP History.json', default={})
        names = (item for item, _ in sorted(
            bookmarks.items(), key=lambda entry: entry[1], reverse=True))
        yield from matching_items(names, query.lower())
