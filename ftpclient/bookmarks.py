"""Read and write FTP bookmarks in fman's shared bookmark store."""
from typing import Optional
from urllib.parse import ParseResult, unquote, urlparse

from fman import load_json

from . import credentials
from .connection_options import load_options, save_options
from .connection_test import ConnectionSettings
from .ftp_session import DEFAULT_PORTS, format_base_url


BOOKMARKS_FILE = 'FTP Bookmarks.json'


def resolve_bookmark(url: str) -> ParseResult:
    """Resolve a saved alias while preserving the URL's path."""
    parsed_url = urlparse(url)
    url_without_path = parsed_url._replace(path='').geturl()

    bookmarks = load_json(BOOKMARKS_FILE, default={})
    if url_without_path in bookmarks:
        parsed_url = urlparse(bookmarks[url_without_path][0])._replace(
            path=parsed_url.path)

    return parsed_url


def bookmark_targets() -> dict[str, str]:
    """Return the saved alias-to-base URL mapping."""
    bookmarks = load_json(BOOKMARKS_FILE, default={})
    return {alias: value[0] for alias, value in bookmarks.items()}


def save_bookmark(
    alias: str, base_url: str, default_path: str,
    web_url: Optional[str] = None,
) -> None:
    """Save one bookmark while resolving aliases as AddFtpBookmark does."""
    from fman import save_json

    bookmarks = load_json(BOOKMARKS_FILE, default={}, save_on_quit=True)
    existing = bookmarks.get(alias, ())
    if base_url in bookmarks:
        base_url = bookmarks[base_url][0]
    saved_web_url = web_url
    if saved_web_url is None and len(existing) > 2:
        saved_web_url = existing[2]
    bookmark = [base_url, default_path]
    if saved_web_url is not None:
        bookmark.append(saved_web_url)
    bookmarks[alias] = tuple(bookmark)
    save_json(BOOKMARKS_FILE)


def save_connection(
    settings: ConnectionSettings, old_alias: Optional[str] = None,
) -> None:
    """Save a bookmark, its options, and its optional stored password."""
    bookmarks = load_json(BOOKMARKS_FILE, default={}, save_on_quit=True)
    alias = settings.alias()
    if old_alias and old_alias != alias:
        bookmarks.pop(old_alias, None)

    save_bookmark(
        alias, settings.bookmark_url(), settings.remote_path or '/',
        settings.web_url)
    base_url = settings.base_url()
    save_options(base_url, settings.options)

    target = credentials.credential_target(base_url)
    if settings.save_password:
        if settings.password:
            credentials.save_password(target, settings.password)
    else:
        credentials.delete_password(target)


def settings_from_bookmark(alias: str) -> ConnectionSettings:
    """Build editable settings from one saved bookmark."""
    bookmarks = load_json(BOOKMARKS_FILE, default={})
    saved = bookmarks[alias]
    parsed = urlparse(saved[0])
    protocol = parsed.scheme
    user = unquote(parsed.username or '')
    host = parsed.hostname or ''
    port = parsed.port or DEFAULT_PORTS.get(protocol, 21)
    base_url = format_base_url(protocol + '://', user, host, port)
    web_url = saved[2] if len(saved) > 2 else ''
    return ConnectionSettings(
        protocol=protocol,
        host=host,
        port=port,
        user=user,
        password='',
        remote_path=saved[1] or '/',
        name=alias.split('://', 1)[-1],
        web_url=web_url,
        save_password=True,
        options=load_options(base_url),
    )


def has_stored_password(settings: ConnectionSettings) -> bool:
    """Return whether the bookmark's password-free URL has a credential."""
    target = credentials.credential_target(settings.base_url())
    return credentials.read_password(target) is not None
