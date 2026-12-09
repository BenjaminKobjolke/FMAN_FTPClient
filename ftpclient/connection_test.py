"""Test a bookmark's connection settings before saving the bookmark."""
from dataclasses import dataclass
from typing import Literal
from urllib.parse import quote

from . import credentials
from .connection_options import ConnectionOptions
from .ftp_session import (
    FtpConnectionError, close_host, format_base_url, open_ftp_host,
)


Protocol = Literal['ftp', 'ftps', 'sftp']


@dataclass(frozen=True)
class ConnectionSettings:
    """Values entered in the bookmark dialog for one connection."""

    protocol: Protocol
    host: str
    port: int
    user: str
    password: str
    remote_path: str
    name: str
    web_url: str
    save_password: bool
    options: ConnectionOptions

    def base_url(self) -> str:
        """Return the password-free key used for credentials and options."""
        return format_base_url(
            self.protocol + '://', self.user, self.host, self.port)

    def bookmark_url(self) -> str:
        """Return a password-free URL, escaping the username for its authority."""
        user_info = quote(self.user, safe='') + '@' if self.user else ''
        return '%s://%s%s:%d%s' % (
            self.protocol, user_info, self.host, self.port,
            self.remote_path or '/')

    def alias(self) -> str:
        """Return the bookmark identifier derived from its protocol and name."""
        return self.protocol + '://' + self.name


def _connection_error(
        settings: ConnectionSettings, error: Exception) -> FtpConnectionError:
    reason = str(error).splitlines()[0] if str(error) else repr(error)
    return FtpConnectionError(
        'Could not connect to %s%s@%s:%d\n\n%s' % (
            settings.protocol + '://', settings.user, settings.host,
            settings.port, reason))


def test_connection(settings: ConnectionSettings) -> str:
    """Connect, list the requested folder and close every opened resource."""
    password = settings.password or credentials.read_password(
        credentials.credential_target(settings.base_url())) or ''
    path = settings.remote_path or '/'

    if settings.protocol in ('ftp', 'ftps'):
        host = None
        try:
            host = open_ftp_host(
                settings.protocol + '://', settings.host, settings.port,
                settings.user, password, settings.options)
            count = len(host.listdir(path))
        except Exception as error:
            raise _connection_error(settings, error) from error
        finally:
            if host is not None:
                close_host(host)
    else:
        from .sftp import (
            _connect_kwargs, _known_hosts_path, _new_sftp_client,
        )

        client = _new_sftp_client(
            settings.host, settings.port, _known_hosts_path())
        sftp = None
        try:
            client.connect(
                settings.host, port=settings.port,
                username=settings.user or None, password=password or None,
                **_connect_kwargs(settings.options))
            sftp = client.open_sftp()
            count = len(sftp.listdir(path))
        except FtpConnectionError:
            raise
        except Exception as error:
            raise _connection_error(settings, error) from error
        finally:
            if sftp is not None:
                try:
                    sftp.close()
                except Exception:
                    pass
            try:
                client.close()
            except Exception:
                pass

    return 'Connected. %d entries in %s' % (count, path)
