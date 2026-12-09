"""Tests for the MCP"""

import collections
import multiprocessing
import typing
import unittest
from unittest import mock

from rejected import config as config_module
from rejected import mcp, process

from . import test_state


class TestMCP(test_state.TestState):
    _obj: mcp.MasterControlProgram
    CONFIG: typing.ClassVar[dict] = {'poll_interval': 30.0, 'Consumers': {}}

    @mock.patch.object(multiprocessing, 'Queue')
    def setUp(self, _mock_queue_unused):
        self.cfg = config_module.Config.model_validate(self.CONFIG)
        self._obj = mcp.MasterControlProgram(self.cfg)

    def test_mcp_init_consumers_dict(self):
        self.assertIsInstance(self._obj.consumers, dict)

    def test_mcp_init_consumers_dict_empty(self):
        self.assertTrue(not self._obj.consumers, dict)

    def test_mcp_init_queue_initialized(self):
        self.assertIsInstance(self._obj.stats_queue, mock.MagicMock)


class MCPTestCase(unittest.TestCase):
    """Base for MCP behavior tests that need a constructed MCP instance."""

    CONFIG: typing.ClassVar[dict] = {'poll_interval': 30.0, 'Consumers': {}}

    @mock.patch.object(multiprocessing, 'Queue')
    def setUp(self, _mock_queue_unused):
        self.cfg = config_module.Config.model_validate(self.CONFIG)
        self._obj = mcp.MasterControlProgram(self.cfg)


class OnSigchldTests(MCPTestCase):
    """#76 — on_sigchld should only stop the daemon on abort/max_messages/
    shutdown, otherwise prune and let the next poll respawn."""

    def _no_active(self):
        return mock.patch.object(
            self._obj, 'active_processes', return_value=[]
        )

    @mock.patch('rejected.mcp.signal.setitimer')
    def test_respawn_path_does_not_stop(self, mock_setitimer):
        self._obj.state = self._obj.STATE_ACTIVE
        with self._no_active():
            self._obj.on_sigchld(0, None)
        self.assertEqual(self._obj.state, self._obj.STATE_ACTIVE)
        mock_setitimer.assert_not_called()

    @mock.patch('rejected.mcp.signal.setitimer')
    def test_child_abort_stops(self, mock_setitimer):
        self._obj.state = self._obj.STATE_ACTIVE
        self._obj.child_abort = True
        with self._no_active():
            self._obj.on_sigchld(0, None)
        self.assertEqual(self._obj.state, self._obj.STATE_STOPPED)
        mock_setitimer.assert_called_once()

    @mock.patch('rejected.mcp.signal.setitimer')
    def test_max_messages_stops(self, mock_setitimer):
        self._obj.state = self._obj.STATE_ACTIVE
        self._obj.max_messages = 10
        with self._no_active():
            self._obj.on_sigchld(0, None)
        self.assertEqual(self._obj.state, self._obj.STATE_STOPPED)
        mock_setitimer.assert_called_once()

    @mock.patch('rejected.mcp.signal.setitimer')
    def test_active_processes_no_stop(self, mock_setitimer):
        self._obj.state = self._obj.STATE_ACTIVE
        with mock.patch.object(
            self._obj, 'active_processes', return_value=[mock.Mock()]
        ):
            self._obj.on_sigchld(0, None)
        self.assertEqual(self._obj.state, self._obj.STATE_ACTIVE)
        mock_setitimer.assert_not_called()


class StartProcessAbortTests(MCPTestCase):
    """#76 — a failed spawn sets child_abort."""

    def test_start_process_sets_child_abort_on_oserror(self):
        self._obj.consumers['foo'] = mcp.Consumer(0, {}, 1, 'foo')
        with mock.patch.object(self._obj, 'new_process') as new_process:
            proc = mock.Mock()
            proc.start.side_effect = OSError('nope')
            new_process.return_value = ('foo-1', proc)
            self._obj.start_process('foo')
        self.assertTrue(self._obj.child_abort)


class ProcessCountGuardTests(MCPTestCase):
    """#91 — respawn paths must bail when not running."""

    def setUp(self):
        super().setUp()
        self._obj.consumers['foo'] = mcp.Consumer(0, {}, 1, 'foo')

    def test_check_process_counts_bails_when_not_running(self):
        self._obj.state = self._obj.STATE_SHUTTING_DOWN
        with mock.patch.object(self._obj, 'start_processes') as start:
            self._obj.check_process_counts()
        start.assert_not_called()

    def test_check_process_counts_runs_when_active(self):
        self._obj.state = self._obj.STATE_ACTIVE
        with mock.patch.object(self._obj, 'start_processes') as start:
            self._obj.check_process_counts()
        start.assert_called_once_with('foo', 1)

    def test_start_processes_bails_when_not_running(self):
        self._obj.state = self._obj.STATE_SHUTTING_DOWN
        with mock.patch.object(self._obj, 'start_process') as start_one:
            self._obj.start_processes('foo', 2)
        start_one.assert_not_called()


class CalculateStatsTests(MCPTestCase):
    """#92 — no input mutation, no aliasing, dead-process baselines."""

    def setUp(self):
        super().setUp()
        self._obj.consumers['foo'] = mcp.Consumer(0, {}, 1, 'foo')

    @staticmethod
    def _data():
        return {
            'timestamp': 123.0,
            'foo': {'foo-1': {'counts': {'processed': 5, 'acked': 5}}},
        }

    def test_does_not_mutate_input_timestamp(self):
        data = self._data()
        self._obj.calculate_stats(data)
        self.assertIn('timestamp', data)

    def test_process_data_not_aliased(self):
        data = self._data()
        stats = self._obj.calculate_stats(data)
        self.assertIsNot(stats['process_data'], data)
        self.assertNotIn('timestamp', stats['process_data'])

    def test_sums_live_process_counts(self):
        stats = self._obj.calculate_stats(self._data())
        self.assertEqual(stats['consumers']['foo']['processed'], 5)

    def test_folds_in_baseline(self):
        self._obj.consumer_baselines['foo'] = collections.Counter(
            {'processed': 10}
        )
        data = {
            'timestamp': 1.0,
            'foo': {'foo-2': {'counts': {'processed': 3}}},
        }
        stats = self._obj.calculate_stats(data)
        self.assertEqual(stats['consumers']['foo']['processed'], 13)


class RetirePollResultsTests(MCPTestCase):
    """#92 — retiring a process prunes its entry and folds its counts."""

    def test_folds_counts_and_prunes(self):
        self._obj.last_poll_results = {
            'foo': {'foo-1': {'counts': {'processed': 7}}}
        }
        self._obj.retire_poll_results('foo', 'foo-1')
        self.assertNotIn('foo-1', self._obj.last_poll_results['foo'])
        self.assertEqual(self._obj.consumer_baselines['foo']['processed'], 7)

    def test_accumulates_across_retirements(self):
        self._obj.last_poll_results = {
            'foo': {
                'foo-1': {'counts': {'processed': 7}},
                'foo-2': {'counts': {'processed': 4}},
            }
        }
        self._obj.retire_poll_results('foo', 'foo-1')
        self._obj.retire_poll_results('foo', 'foo-2')
        self.assertEqual(self._obj.consumer_baselines['foo']['processed'], 11)

    def test_missing_entry_is_noop(self):
        self._obj.last_poll_results = {'foo': {}}
        self._obj.retire_poll_results('foo', 'foo-1')
        self.assertNotIn('foo', self._obj.consumer_baselines)


class ShutdownTimeoutTests(MCPTestCase):
    def test_default(self):
        self.assertEqual(self._obj.shutdown_timeout, 5.0)

    @mock.patch('rejected.mcp.signal')
    @mock.patch('rejected.mcp.multiprocessing.active_children')
    @mock.patch('rejected.mcp.time.sleep')
    def test_waits_for_shutdown_timeout(self, sleep, _children, _signal):
        self._obj.shutdown_timeout = 30.0
        with (
            mock.patch.object(
                self._obj, 'active_processes', return_value=[mock.Mock()]
            ),
            mock.patch.object(self._obj, 'kill_processes') as kill,
        ):
            self._obj.stop_processes()
        self.assertEqual(sleep.call_count, 60)
        kill.assert_called_once()


class InitializeErrorTests(MCPTestCase):
    """The MCP shuts down after max_errors initialize() failures."""

    def setUp(self):
        super().setUp()
        self._obj.consumers['foo'] = mcp.Consumer(0, {}, 1, 'foo')
        self._obj.consumer_cfg = {'foo': mock.Mock(max_errors=2)}

    def _remove_dead_child(self, exitcode):
        child = mock.Mock(pid=1, exitcode=exitcode)
        child.is_alive.return_value = False
        self._obj.consumers['foo'].processes['foo-1'] = child
        self._obj.remove_consumer_process('foo', 'foo-1')

    def test_shuts_down_at_max_errors(self):
        self._remove_dead_child(process.Process.EXIT_INITIALIZE_ERROR)
        self.assertFalse(self._obj.stop_requested)
        self._remove_dead_child(process.Process.EXIT_INITIALIZE_ERROR)
        self.assertTrue(self._obj.stop_requested)

    def test_nested_removal_counts_child_once(self):
        """A SIGCHLD pass inside the report must not count the child."""
        original = self._obj.on_initialize_error

        def nested(consumer):
            self._obj.remove_consumer_process('foo', 'foo-1')
            original(consumer)

        with mock.patch.object(
            self._obj, 'on_initialize_error', side_effect=nested
        ):
            self._remove_dead_child(process.Process.EXIT_INITIALIZE_ERROR)
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 1)

    def test_other_exit_codes_are_not_counted(self):
        self._remove_dead_child(0)
        self._remove_dead_child(1)
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 0)
        self.assertFalse(self._obj.stop_requested)

    @mock.patch('rejected.mcp.prometheus')
    def test_reported_stats_reset_the_count(self, _prometheus):
        self._remove_dead_child(process.Process.EXIT_INITIALIZE_ERROR)
        self._obj.poll_data = {'timestamp': 0}
        self._obj.collect_results(
            {'consumer_name': 'foo', 'name': 'foo-2', 'counts': {}}
        )
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 0)


@mock.patch('rejected.mcp.os.kill')
@mock.patch('rejected.mcp.psutil.Process')
class UnresponsiveInitializeTests(MCPTestCase):
    """A watchdog kill of a process in initialize() is an init failure."""

    def setUp(self):
        super().setUp()
        self._obj.consumers['foo'] = mcp.Consumer(0, {}, 1, 'foo')
        self._obj.consumer_cfg = {'foo': mock.Mock(max_errors=2)}
        self._obj.unresponsive['foo-1'] = self._obj.MAX_UNRESPONSIVE_COUNT

    def _kill(self, alive=True, exitcode=None):
        child = mock.Mock(pid=12345, exitcode=exitcode)
        child.is_alive.return_value = alive
        self._obj.consumers['foo'].processes['foo-1'] = child
        self._obj.active_processes(use_cache=False)

    def test_kill_without_stats_counts(self, _process, kill):
        self._kill()
        kill.assert_called_once()
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 1)

    def test_kill_with_stats_does_not_count(self, _process, kill):
        self._obj.last_poll_results['foo'] = {'foo-1': {'counts': {}}}
        self._kill()
        kill.assert_called_once()
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 0)

    def test_entry_removed_before_stats_retired(self, _process, _kill):
        """A nested scan during retire must not find a child with stats."""
        self._obj.last_poll_results['foo'] = {'foo-1': {'counts': {}}}
        original = self._obj.retire_poll_results

        def nested(consumer, name):
            original(consumer, name)
            self._obj.active_processes(use_cache=False)

        with mock.patch.object(
            self._obj, 'retire_poll_results', side_effect=nested
        ):
            self._kill()
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 0)

    def test_kill_counts_once_with_init_exit_code(self, _process, _kill):
        self._kill(False, process.Process.EXIT_INITIALIZE_ERROR)
        self.assertEqual(self._obj.consumers['foo'].initialize_errors, 1)

    def test_kills_shut_down_at_max_errors(self, _process, _kill):
        self._kill()
        self.assertFalse(self._obj.stop_requested)
        self._kill()
        self.assertTrue(self._obj.stop_requested)
