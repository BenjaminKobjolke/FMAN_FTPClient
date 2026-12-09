"""Persist optional connection behavior per password-free server URL."""
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from fman import load_json, save_json

from .ftp_session import SOCKET_TIMEOUT_SECS


OPTIONS_FILE = 'FTP Connection Options.json'
MIN_TIMEOUT_SECS = 5
MAX_TIMEOUT_SECS = 300


@dataclass(frozen=True)
class ConnectionOptions:
    """Optional per-server settings; defaults preserve existing connections."""

    passive: bool = True
    timeout: int = SOCKET_TIMEOUT_SECS
    key_file: str = ''

    @classmethod
    def from_json(cls, data: object) -> 'ConnectionOptions':
        """Load supported values, ignoring malformed fields independently."""
        if not isinstance(data, Mapping):
            return cls()

        passive = data.get('passive', True)
        if not isinstance(passive, bool):
            passive = True

        timeout = data.get('timeout', SOCKET_TIMEOUT_SECS)
        if not isinstance(timeout, int) or isinstance(timeout, bool):
            timeout = SOCKET_TIMEOUT_SECS
        timeout = max(MIN_TIMEOUT_SECS, min(MAX_TIMEOUT_SECS, timeout))

        key_file = data.get('key_file', '')
        if not isinstance(key_file, str):
            key_file = ''
        return cls(passive, timeout, key_file)

    def to_json(self) -> dict[str, Any]:
        """Return the stable JSON representation used by fman's settings API."""
        return {
            'passive': self.passive,
            'timeout': self.timeout,
            'key_file': self.key_file,
        }


def load_options(base_url: str) -> ConnectionOptions:
    """Return saved options or defaults for a password-free base URL."""
    saved_options = load_json(OPTIONS_FILE, default={})
    if not isinstance(saved_options, Mapping):
        return ConnectionOptions()
    return ConnectionOptions.from_json(saved_options.get(base_url))


def save_options(base_url: str, options: ConnectionOptions) -> None:
    """Persist options, removing entries that match the built-in defaults."""
    saved_options = load_json(
        OPTIONS_FILE, default={}, save_on_quit=True)
    if not isinstance(saved_options, dict):
        saved_options = {}

    if options == ConnectionOptions():
        saved_options.pop(base_url, None)
    else:
        saved_options[base_url] = options.to_json()
    save_json(OPTIONS_FILE)
