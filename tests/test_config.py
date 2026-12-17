"""Tests for rejected.config"""

import unittest

from rejected import config as config_module


class SettingsSetdefaultTests(unittest.TestCase):
    def test_missing_key_is_set_and_returned(self):
        settings = config_module.Settings({'foo': 'bar'})
        self.assertEqual(settings.setdefault('baz', 'qux'), 'qux')
        self.assertEqual(settings['baz'], 'qux')

    def test_missing_key_without_default_is_none(self):
        settings = config_module.Settings({'foo': 'bar'})
        self.assertIsNone(settings.setdefault('baz'))
        self.assertIn('baz', settings)
        self.assertIsNone(settings['baz'])

    def test_existing_key_is_kept(self):
        settings = config_module.Settings({'foo': 'bar'})
        self.assertEqual(settings.setdefault('foo', 'other'), 'bar')
        self.assertEqual(settings['foo'], 'bar')

    def test_existing_falsy_value_is_kept(self):
        settings = config_module.Settings({'foo': 'bar', 'zero': 0})
        self.assertEqual(settings.setdefault('zero', 5), 0)

    def test_mutable_default_is_stored_by_reference(self):
        settings = config_module.Settings({'foo': 'bar'})
        default: dict[str, int] = {}
        value = settings.setdefault('nested', default)
        self.assertIs(value, default)
        value['count'] = 1
        self.assertEqual(settings['nested'], {'count': 1})
        self.assertIs(settings.setdefault('nested', {}), default)

    def test_writes_through_to_wrapped_dict(self):
        data = {'foo': 'bar'}
        settings = config_module.Settings(data)
        settings.setdefault('baz', 'qux')
        self.assertEqual(data['baz'], 'qux')

    def test_matches_dict_setdefault(self):
        for initial, key, default in (
            ({'a': 1}, 'a', 2),
            ({'a': 1}, 'b', 2),
            ({'a': None}, 'a', 2),
        ):
            expected = dict(initial)
            settings = config_module.Settings(dict(initial))
            self.assertEqual(
                settings.setdefault(key, default),
                expected.setdefault(key, default),
            )
            self.assertEqual(dict(settings.items()), expected)
