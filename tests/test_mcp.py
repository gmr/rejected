"""Tests for the MCP"""
import multiprocessing
import time

try:
    from unittest import mock
except ImportError:
    import mock

from helper import config
from rejected import mcp

from . import test_state


class TestMCP(test_state.TestState):

    CONFIG = {'poll_interval': 30.0, 'log_stats': True, 'Consumers': {}}

    @mock.patch.object(multiprocessing, 'Queue')
    def setUp(self, _mock_queue_unused):
        self.cfg = config.Config()
        self.cfg.application.update(self.CONFIG)
        self._obj = mcp.MasterControlProgram(self.cfg)

    def test_mcp_init_consumers_dict(self):
        self.assertIsInstance(self._obj.consumers, dict)

    def test_mcp_init_consumers_dict_empty(self):
        self.assertTrue(not self._obj.consumers, dict)

    def test_mcp_init_queue_initialized(self):
        self.assertIsInstance(self._obj.stats_queue, mock.MagicMock)

    def test_shutdown_timeout_default(self):
        self.assertEqual(self._obj.shutdown_timeout,
                         mcp.MasterControlProgram.SHUTDOWN_TIMEOUT)

    def new_mcp(self, shutdown_timeout):
        """Create a MasterControlProgram with the given ``shutdown_timeout``
        in its configuration.

        :param shutdown_timeout: the configured value
        :rtype: rejected.mcp.MasterControlProgram

        """
        cfg = config.Config()
        cfg.application.update(self.CONFIG)
        cfg.application['shutdown_timeout'] = shutdown_timeout
        with mock.patch.object(multiprocessing, 'Queue'):
            return mcp.MasterControlProgram(cfg)

    def test_shutdown_timeout_from_config(self):
        self.assertEqual(self.new_mcp(30).shutdown_timeout, 30.0)

    def test_shutdown_timeout_from_config_string(self):
        self.assertEqual(self.new_mcp('2.5').shutdown_timeout, 2.5)

    def test_shutdown_timeout_invalid_values_use_default(self):
        default = mcp.MasterControlProgram.SHUTDOWN_TIMEOUT
        for value in ['5s', None, 0, -1, float('nan'), float('inf'), [5]]:
            with mock.patch('rejected.mcp.LOGGER') as logger:
                self.assertEqual(self.new_mcp(value).shutdown_timeout,
                                 default, 'for %r' % (value,))
            self.assertEqual(logger.error.call_count, 1, 'for %r' % (value,))

    def stop_processes_setup(self, active_processes, now=None):
        """Patch the OS level calls that ``stop_processes`` makes.

        Only the ``time`` module as seen by ``rejected.mcp`` is replaced so
        that other modules, such as ``rejected.state`` and ``logging``,
        keep using the real clock.

        :param list active_processes: the successive return values of
            ``active_processes``
        :param callable now: optional replacement for the monotonic clock
        :returns: the mocks standing in for ``time.sleep`` and
            ``kill_processes``

        """
        for target in ['rejected.mcp.signal',
                       'rejected.mcp.multiprocessing.active_children']:
            patcher = mock.patch(target)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch.object(self._obj, 'active_processes',
                                    side_effect=active_processes)
        patcher.start()
        self.addCleanup(patcher.stop)
        kill = mock.patch.object(self._obj, 'kill_processes')
        kill_processes = kill.start()
        self.addCleanup(kill.stop)
        clock = mock.patch('rejected.mcp.time')
        mock_time = clock.start()
        self.addCleanup(clock.stop)
        mock_time.monotonic.side_effect = now or time.monotonic
        return mock_time.sleep, kill_processes

    def test_stop_processes_without_active_processes(self):
        sleep, kill_processes = self.stop_processes_setup([[], []])
        self._obj.stop_processes()
        self.assertEqual(sleep.call_count, 0)
        self.assertEqual(kill_processes.call_count, 0)
        self.assertTrue(self._obj.is_stopped)

    def test_stop_processes_waits_for_processes_to_exit(self):
        proc = mock.Mock(pid=12345)
        sleep, kill_processes = self.stop_processes_setup(
            [[proc], [proc], [], []])
        self._obj.stop_processes()
        self.assertEqual(sleep.call_args_list,
                         [mock.call(0.5), mock.call(0.5)])
        self.assertEqual(kill_processes.call_count, 0)
        self.assertTrue(self._obj.is_stopped)

    def test_stop_processes_kills_after_shutdown_timeout(self):
        self._obj.shutdown_timeout = 1.0
        proc = mock.Mock(pid=12345)
        clock = [100.0]

        def now():
            clock[0] += 0.4
            return clock[0]

        sleep, kill_processes = self.stop_processes_setup(
            [[proc], [proc], [proc], [proc], [proc]], now)
        self._obj.stop_processes()
        # The clock reads 100.4 when the deadline is set, so the deadline is
        # 101.4. The remaining time is then 0.6 at 100.8 and 0.2 at 101.2,
        # and the deadline has passed at 101.6.
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(sleep.call_args_list[0], mock.call(0.5))
        self.assertAlmostEqual(sleep.call_args_list[1][0][0], 0.2)
        self.assertEqual(kill_processes.call_count, 1)
