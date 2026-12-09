"""Focused checks that FTP sessions receive saved timeout and passive options."""
import importlib
import os
import sys
import types


HERE = os.path.dirname(os.path.abspath(__file__))
fman = types.ModuleType('fman')
fman.__path__ = []
fman.load_json = lambda name, default=None, save_on_quit=False: \
    {} if default is None else default
fman.save_json = lambda name: None
sys.modules['fman'] = fman
package = types.ModuleType('ftpclient')
package.__path__ = [os.path.join(HERE, 'ftpclient')]
sys.modules['ftpclient'] = package

session_module = importlib.import_module('ftpclient.ftp_session')
options_module = importlib.import_module('ftpclient.connection_options')
ConnectionOptions = options_module.ConnectionOptions


def capture_factory(scheme):
    captured = {}

    class FakeHost:
        use_list_a_option = True

        def __init__(self):
            self.stat_cache = types.SimpleNamespace(resize=lambda size: None)

    def make_host(*args, **kwargs):
        captured['args'] = args
        captured['kwargs'] = kwargs
        return FakeHost()

    session_module.ftputil.FTPHost = make_host
    session_module.open_ftp_host(
        scheme, 'example.com', 2121, 'alice', 'secret',
        ConnectionOptions(passive=False, timeout=17))
    return captured['kwargs']['session_factory']


def test_factory_captures_timeout_and_passive_for_ftp_and_ftps():
    for scheme, expected_class in (
        ('ftp://', session_module.FtpSession),
        ('ftps://', session_module.FtpTlsSession),
    ):
        factory = capture_factory(scheme)
        assert factory.func is expected_class
        assert factory.keywords == {'timeout': 17, 'passive': False}


test_factory_captures_timeout_and_passive_for_ftp_and_ftps()
print('FTP session option checks passed')
