"""Tests for rejected.controller"""

import argparse
import signal
import sys
import unittest
from unittest import mock

import rejected.controller
from rejected import config as config_module


def _make_args(**kwargs):
    defaults = {
        'config': '/etc/rejected/config.yaml',
        'consumer': None,
        'profile': None,
        'prepend_path': None,
        'quantity': None,
        'max_messages': None,
    }
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


def _make_config(**kwargs):
    return config_module.Config.model_validate(kwargs)


class ControllerInitTests(unittest.TestCase):
    def test_defaults(self):
        ctrl = rejected.controller.Controller(_make_args(), _make_config())
        self.assertIsNone(ctrl._mcp)
        self.assertFalse(ctrl._reload_requested)
        self.assertFalse(ctrl._shutdown_requested)
        self.assertFalse(ctrl._sentry_client)
        self.assertIsNone(ctrl._posthog_client)

    def test_posthog_properties_from_config(self):
        mock_posthog = mock.Mock()
        root = rejected.controller.logging.getLogger()
        handlers = root.handlers[:]
        try:
            with (
                mock.patch('rejected.controller.posthog', mock_posthog),
                mock.patch.dict('os.environ', {}, clear=True),
            ):
                rejected.controller.Controller(
                    _make_args(),
                    _make_config(
                        posthog_api_key='phc_a',
                        posthog_properties={
                            'team': 'platform',
                            'rejected_version': 'ignored',
                            'environment': 'ignored',
                        },
                    ),
                )
        finally:
            root.handlers[:] = handlers
        mock_posthog.Posthog.assert_called_once_with(
            'phc_a',
            host=None,
            super_properties={
                'team': 'platform',
                'rejected_version': rejected.controller.__version__,
            },
        )

    def test_stores_args_and_config(self):
        args = _make_args()
        cfg = _make_config()
        ctrl = rejected.controller.Controller(args, cfg)
        self.assertIs(ctrl.args, args)
        self.assertIs(ctrl.config, cfg)


class ControllerSignalTests(unittest.TestCase):
    def setUp(self):
        self.ctrl = rejected.controller.Controller(
            _make_args(), _make_config()
        )
        self.mcp = mock.Mock()
        self.ctrl._mcp = self.mcp

    def test_on_sigterm_sets_shutdown_requested(self):
        self.ctrl._on_sigterm(signal.SIGTERM, None)
        self.assertTrue(self.ctrl._shutdown_requested)

    def test_on_sigterm_requests_mcp_stop(self):
        self.ctrl._on_sigterm(signal.SIGTERM, None)
        self.assertTrue(self.mcp.stop_requested)

    def test_on_sigterm_does_not_stop_processes_in_handler(self):
        self.ctrl._on_sigterm(signal.SIGTERM, None)
        self.mcp.stop_processes.assert_not_called()

    def test_on_sigterm_no_mcp(self):
        self.ctrl._mcp = None
        self.ctrl._on_sigterm(signal.SIGTERM, None)  # should not raise
        self.assertTrue(self.ctrl._shutdown_requested)

    def test_on_sighup_sets_reload_requested(self):
        self.ctrl._on_sighup(signal.SIGHUP, None)
        self.assertTrue(self.ctrl._reload_requested)

    def test_on_sighup_requests_mcp_stop(self):
        self.ctrl._on_sighup(signal.SIGHUP, None)
        self.assertTrue(self.mcp.stop_requested)

    def test_on_sighup_does_not_stop_processes_in_handler(self):
        self.ctrl._on_sighup(signal.SIGHUP, None)
        self.mcp.stop_processes.assert_not_called()

    def test_on_sighup_no_mcp(self):
        self.ctrl._mcp = None
        self.ctrl._on_sighup(signal.SIGHUP, None)  # should not raise
        self.assertTrue(self.ctrl._reload_requested)

    def test_on_sighup_does_not_set_shutdown_requested(self):
        self.ctrl._on_sighup(signal.SIGHUP, None)
        self.assertFalse(self.ctrl._shutdown_requested)


class ControllerRunTests(unittest.TestCase):
    def setUp(self):
        self.ctrl = rejected.controller.Controller(
            _make_args(), _make_config()
        )

    def test_normal_run_starts_mcp_once(self):
        mock_mcp = mock.Mock()
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()
        mock_mcp.run.assert_called_once()

    def test_prepend_path_inserted(self):
        self.ctrl.args.prepend_path = '/some/path'
        mock_mcp = mock.Mock()
        original_path = sys.path[:]
        try:
            with mock.patch(
                'rejected.controller.mcp.MasterControlProgram',
                return_value=mock_mcp,
            ):
                with mock.patch.object(self.ctrl, '_setup_signals'):
                    self.ctrl.run()
            self.assertEqual(sys.path[0], '/some/path')
        finally:
            sys.path[:] = original_path

    def test_keyboard_interrupt_exits_cleanly(self):
        mock_mcp = mock.Mock()
        mock_mcp.run.side_effect = KeyboardInterrupt
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()  # should not raise

    def test_exception_propagates(self):
        mock_mcp = mock.Mock()
        mock_mcp.run.side_effect = RuntimeError('boom')
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                with self.assertRaises(RuntimeError):
                    self.ctrl.run()

    def test_shutdown_requested_skips_loop(self):
        self.ctrl._shutdown_requested = True
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram'
        ) as mock_cls:
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()
        mock_cls.assert_not_called()

    def test_normal_run_stops_processes(self):
        mock_mcp = mock.Mock()
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()
        mock_mcp.stop_processes.assert_called_once()

    def test_keyboard_interrupt_stops_processes(self):
        mock_mcp = mock.Mock()
        mock_mcp.run.side_effect = KeyboardInterrupt
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()
        mock_mcp.stop_processes.assert_called_once()

    def test_exception_stops_processes_before_reraise(self):
        mock_mcp = mock.Mock()
        mock_mcp.run.side_effect = RuntimeError('boom')
        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                with self.assertRaises(RuntimeError):
                    self.ctrl.run()
        mock_mcp.stop_processes.assert_called_once()

    def test_shutdown_during_construction_skips_run(self):
        mock_mcp = mock.Mock()

        def construct(*_args, **_kwargs):
            # Simulate a SIGTERM arriving while the MCP is being built
            self.ctrl._shutdown_requested = True
            return mock_mcp

        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            side_effect=construct,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                self.ctrl.run()
        mock_mcp.run.assert_not_called()
        mock_mcp.stop_processes.assert_not_called()


class ControllerReloadTests(unittest.TestCase):
    def setUp(self):
        self.cfg = _make_config()
        self.ctrl = rejected.controller.Controller(_make_args(), self.cfg)

    def _run_with_reload(self, new_cfg=None, load_raises=None):
        """Run the controller, simulate a SIGHUP on the first MCP run."""
        call_count = 0
        new_cfg = new_cfg or _make_config(poll_interval=30.0)

        def fake_mcp_run():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                self.ctrl._reload_requested = True

        mock_mcp = mock.Mock()
        mock_mcp.run.side_effect = fake_mcp_run

        if load_raises is not None:
            load_target = mock.patch(
                'rejected.controller.config_module.load',
                side_effect=load_raises,
            )
        else:
            load_target = mock.patch(
                'rejected.controller.config_module.load', return_value=new_cfg
            )

        with mock.patch(
            'rejected.controller.mcp.MasterControlProgram',
            return_value=mock_mcp,
        ):
            with mock.patch.object(self.ctrl, '_setup_signals'):
                with load_target:
                    self.ctrl.run()

        return mock_mcp, call_count

    def test_reload_starts_second_mcp(self):
        _, call_count = self._run_with_reload()
        self.assertEqual(call_count, 2)

    def test_reload_updates_config(self):
        new_cfg = _make_config(poll_interval=99.0)
        self._run_with_reload(new_cfg=new_cfg)
        self.assertEqual(self.ctrl.config.poll_interval, 99.0)

    def test_reload_file_not_found_keeps_previous_config(self):
        self._run_with_reload(load_raises=FileNotFoundError('gone'))
        self.assertIs(self.ctrl.config, self.cfg)

    def test_reload_invalid_config_keeps_previous_config(self):
        self._run_with_reload(load_raises=ValueError('bad yaml'))
        self.assertIs(self.ctrl.config, self.cfg)

    def test_reload_toml_decode_error_keeps_previous_config(self):
        self._run_with_reload(load_raises=ValueError('invalid toml'))
        self.assertIs(self.ctrl.config, self.cfg)

    def test_reload_still_restarts_after_load_failure(self):
        _, call_count = self._run_with_reload(
            load_raises=FileNotFoundError('gone')
        )
        self.assertEqual(call_count, 2)

    def test_reload_flag_cleared_each_iteration(self):
        self._run_with_reload()
        self.assertFalse(self.ctrl._reload_requested)

    def test_reload_replaces_posthog_client(self):
        mock_posthog = mock.Mock()
        old_client, new_client = mock.Mock(), mock.Mock()
        mock_posthog.Posthog.side_effect = [old_client, new_client]
        root = rejected.controller.logging.getLogger()
        handlers = root.handlers[:]
        try:
            with mock.patch('rejected.controller.posthog', mock_posthog):
                self.ctrl = rejected.controller.Controller(
                    _make_args(), _make_config(posthog_api_key='phc_a')
                )
                self._run_with_reload(
                    new_cfg=_make_config(posthog_api_key='phc_b')
                )
            self.assertIs(self.ctrl._posthog_client, new_client)
            old_client.shutdown.assert_called_once()
            clients = [
                h.client
                for h in root.handlers
                if isinstance(h, rejected.controller.log.PostHogHandler)
            ]
            self.assertEqual(clients, [new_client])
        finally:
            root.handlers[:] = handlers

    def test_reload_without_key_disables_posthog(self):
        mock_posthog = mock.Mock()
        old_client = mock.Mock()
        mock_posthog.Posthog.return_value = old_client
        root = rejected.controller.logging.getLogger()
        handlers = root.handlers[:]
        try:
            with mock.patch('rejected.controller.posthog', mock_posthog):
                self.ctrl = rejected.controller.Controller(
                    _make_args(), _make_config(posthog_api_key='phc_a')
                )
                self._run_with_reload(new_cfg=_make_config())
            self.assertIsNone(self.ctrl._posthog_client)
            old_client.shutdown.assert_called_once()
        finally:
            root.handlers[:] = handlers
