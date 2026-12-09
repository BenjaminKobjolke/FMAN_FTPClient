"""Offline connection-test integration checks for FTP, FTPS and SFTP.

Run: python test_connection_test.py
"""
import importlib
import os
import shutil
import tempfile

import sftp_test_support
from ftp_server_support import FTP_TEST_PASSWORD, FTP_TEST_USER, FtpTestServer


HERE = os.path.dirname(os.path.abspath(__file__))
TEST_VENDOR = os.path.join(HERE, 'test-vendor')


def _settings(protocol, port, password=FTP_TEST_PASSWORD):
    connection_test = importlib.import_module('ftpclient.connection_test')
    options = importlib.import_module('ftpclient.connection_options')
    return connection_test.ConnectionSettings(
        protocol=protocol,
        host='127.0.0.1',
        port=port,
        user=FTP_TEST_USER,
        password=password,
        remote_path='/folder',
        name='local test',
        web_url='',
        save_password=True,
        options=options.ConnectionOptions(),
    )


def main() -> None:
    if not all(os.path.isdir(os.path.join(TEST_VENDOR, package)) for package in (
            'pyftpdlib', 'OpenSSL')):
        print('SKIP: test-vendor/ is missing; run tools\\vendor_test_deps.bat')
        return

    connection_test = importlib.import_module('ftpclient.connection_test')
    ftp_session = importlib.import_module('ftpclient.ftp_session')
    original_set_pasv = ftp_session.FtpSession.set_pasv
    passive_modes = []

    def capture_passive_mode(session, passive):
        passive_modes.append(passive)
        return original_set_pasv(session, passive)

    ftp_session.FtpSession.set_pasv = capture_passive_mode
    servers = []
    try:
        server = FtpTestServer()
        servers.append(server)
        os.makedirs(os.path.join(server.root, 'folder'))
        with open(os.path.join(server.root, 'folder', 'source.txt'), 'wb') as stream:
            stream.write(b'local connection test')

        settings = _settings('ftp', server.port)
        assert settings.base_url() == \
            'ftp://user@127.0.0.1:%d' % server.port
        assert settings.bookmark_url() == \
            'ftp://user@127.0.0.1:%d/folder' % server.port
        assert settings.alias() == 'ftp://local test'
        assert connection_test.test_connection(settings) == \
            'Connected. 1 entries in /folder'
        assert passive_modes == [True], passive_modes
        try:
            connection_test.test_connection(
                _settings('ftp', server.port, password='wrong'))
        except ftp_session.FtpConnectionError as error:
            assert str(error).splitlines()[0] == \
                'Could not connect to ftp://user@127.0.0.1:%d' % server.port
        else:
            raise AssertionError('expected wrong FTP password to fail')

        sftp_root = sftp_test_support.temp_root
        os.makedirs(os.path.join(sftp_root, 'folder'), exist_ok=True)
        with open(os.path.join(sftp_root, 'folder', 'source.txt'), 'wb') as stream:
            stream.write(b'local SFTP connection test')
        sftp_server = sftp_test_support.SftpTestServer(root=sftp_root)
        servers.append(sftp_server)
        sftp = importlib.import_module('ftpclient.sftp')
        original_confirm = sftp._confirm_host_key
        original_known_hosts_path = sftp._known_hosts_path
        known_hosts_dir = tempfile.mkdtemp(prefix='ftpclient-connection-test-')
        sftp._confirm_host_key = lambda *args: True
        sftp._known_hosts_path = lambda: os.path.join(
            known_hosts_dir, 'known_hosts')
        try:
            assert connection_test.test_connection(
                _settings('sftp', sftp_server.port)) == \
                'Connected. 1 entries in /folder'
        finally:
            sftp._confirm_host_key = original_confirm
            sftp._known_hosts_path = original_known_hosts_path
            shutil.rmtree(known_hosts_dir, ignore_errors=True)

        print('FTP and SFTP connection-test checks passed')
    finally:
        ftp_session.FtpSession.set_pasv = original_set_pasv
        for server in reversed(servers):
            server.close()
        shutil.rmtree(sftp_test_support.temp_root, ignore_errors=True)


if __name__ == '__main__':
    main()
