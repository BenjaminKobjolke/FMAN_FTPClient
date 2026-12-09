"""Focused persistence and validation checks for per-server connection options."""
import importlib
import os
import sys
import types


HERE = os.path.dirname(os.path.abspath(__file__))
settings = {}


def load_json(name, default=None, save_on_quit=False):
    return settings.setdefault(name, default if default is not None else {})


fman = types.ModuleType('fman')
fman.__path__ = []
fman.load_json = load_json
fman.save_json = lambda name: None
sys.modules['fman'] = fman
package = types.ModuleType('ftpclient')
package.__path__ = [os.path.join(HERE, 'ftpclient')]
sys.modules['ftpclient'] = package

options_module = importlib.import_module('ftpclient.connection_options')
ConnectionOptions = options_module.ConnectionOptions


def test_json_round_trip_and_timeout_clamping():
    options = ConnectionOptions.from_json({
        'passive': False,
        'timeout': 301,
        'key_file': 'C:/keys/site.pem',
    })
    assert options == ConnectionOptions(False, 300, 'C:/keys/site.pem')
    assert options.to_json() == {
        'passive': False,
        'timeout': 300,
        'key_file': 'C:/keys/site.pem',
    }
    assert ConnectionOptions.from_json({'timeout': 1}).timeout == 5


def test_missing_entry_uses_defaults_and_invalid_fields_are_ignored():
    defaults = ConnectionOptions()
    assert options_module.load_options('ftp://alice@example.com:21') == defaults
    assert ConnectionOptions.from_json(None) == defaults
    assert ConnectionOptions.from_json({
        'passive': 'false', 'timeout': '10', 'key_file': None,
    }) == defaults
    assert ConnectionOptions.from_json({
        'passive': False, 'timeout': 15, 'key_file': 4,
    }) == ConnectionOptions(False, 15, '')


def test_saving_defaults_removes_the_entry():
    settings[options_module.OPTIONS_FILE] = {
        'ftp://alice@example.com:21': {'timeout': 45},
        'ftp://bob@example.com:21': {'timeout': 50},
    }
    options_module.save_options(
        'ftp://alice@example.com:21', ConnectionOptions())
    assert settings[options_module.OPTIONS_FILE] == {
        'ftp://bob@example.com:21': {'timeout': 50},
    }


def test_non_default_options_are_saved_and_loaded():
    options = ConnectionOptions(False, 11, 'site.pem')
    options_module.save_options('ftp://alice@example.com:21', options)
    assert options_module.load_options('ftp://alice@example.com:21') == options


test_json_round_trip_and_timeout_clamping()
test_missing_entry_uses_defaults_and_invalid_fields_are_ignored()
test_saving_defaults_removes_the_entry()
test_non_default_options_are_saved_and_loaded()
print('Connection option checks passed')
