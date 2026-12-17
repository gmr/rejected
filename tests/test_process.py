"""Tests for rejected.process"""
import copy
import signal
try:
    from unittest import mock
except ImportError:
    import mock

from helper import config as helper_config
from pika import exceptions
from rejected import __version__, consumer, data, process
from tornado import concurrent, gen, locks, testing

from . import mocks, test_state


class TestProcess(testing.AsyncTestCase, test_state.TestState):

    config = {
        'stats': {
            'influxdb': {
                'enabled': False
            },
            'statsd': {
                'enabled': False
            }
        },
        'Connections': {
            'MockConnection': {
                'host': 'localhost',
                'port': 5672,
                'user': 'guest',
                'pass': 'guest',
                'vhost': '/'
            },
            'MockRemoteConnection': {
                'host': 'remotehost',
                'port': 5672,
                'user': 'guest',
                'pass': 'guest',
                'vhost': '/'
            },
            'MockRemoteSSLConnection': {
                'host': 'remotehost',
                'port': 5672,
                'user': 'guest',
                'pass': 'guest',
                'vhost': '/',
                'ssl_options': {
                    'prototcol': 2,
                }
            }
        },
        'Consumers': {
            'MockConsumer': {
                'consumer': 'tests.mocks.MockConsumer',
                'connections': ['MockConnection'],
                'config': {'test_value': True,
                           'num_value': 100},
                'min': 2,
                'max': 5,
                'max_errors': 10,
                'qos_prefetch': 5,
                'ack': True,
                'queue': 'mock_queue'
            },
            'MockConsumer2': {
                'consumer': 'mock_consumer.MockConsumer',
                'connections': ['MockConnection', 'MockRemoteConnection'],
                'config': {'num_value': 50},
                'min': 1,
                'max': 2,
                'queue': 'mock_you'
            },
            'MockConsumer3': {
                'consumer': 'mock_consumer.MockConsumer',
                'connections': ['MockRemoteSSLConnection'],
                'config': {'num_value': 50},
                'min': 1,
                'max': 2,
                'queue': 'mock_you2'
            }
        }
    }
    logging_config = helper_config.LoggingConfig(helper_config.Config.LOGGING)

    mock_args = {
        'config': config,
        'consumer_name': 'MockConsumer',
        'stats_queue': 'StatsQueue',
        'logging_config': helper_config.Config.LOGGING
    }

    def setUp(self):
        super(TestProcess, self).setUp()
        self._obj = self.new_process()

    def tearDown(self):
        del self._obj

    def new_kwargs(self, kwargs):
        return copy.deepcopy(kwargs)

    def new_process(self, kwargs=None):
        with mock.patch('multiprocessing.Process'):
            return process.Process(
                group=None,
                name='MockProcess',
                kwargs=kwargs or self.new_kwargs(self.mock_args))

    def setup_process(self, new_process):
        """Run ``setup`` on the test IOLoop without installing the stop
        signal handler in the test process.

        :param rejected.process.Process new_process: the process to set up

        """
        new_process.ioloop = self.io_loop
        with mock.patch.object(self.io_loop.asyncio_loop,
                               'add_signal_handler'):
            new_process.setup()

    def test_app_id(self):
        expectation = 'rejected/%s' % __version__
        self.assertEqual(self._obj.AMQP_APP_ID, expectation)

    def test_startup_state(self):
        new_process = self.new_process()
        self.assertEqual(new_process.state, process.Process.STATE_INITIALIZING)

    def test_startup_time(self):
        mock_time = 123456789.012345
        with mock.patch('time.time', return_value=mock_time):
            new_process = self.new_process()
            self.assertEqual(new_process.state_start, mock_time)

    def test_startup_consumer_is_none(self):
        new_process = self.new_process()
        self.assertIsNone(new_process.consumer)

    def test_get_config(self):
        conn = 'MockConnection'
        name = 'MockConsumer'
        number = 5
        pid = 1234
        expectation = {
            'connection': self.config['Connections'][conn],
            'consumer_name': name,
            'process_name': '%s_%i_tag_%i' % (name, pid, number)
        }
        with mock.patch('os.getpid', return_value=pid):
            self.assertEqual(self._obj.get_config(self.config, number, name,
                                                  conn), expectation)

    def test_get_consumer_with_invalid_consumer(self):
        cfg = self.config['Consumers']['MockConsumer2']
        self.assertIsNone(self._obj.get_consumer(cfg))

    def test_get_consumer_version_output(self):
        config = {'consumer': 'tests.mocks.MockConsumer'}
        with mock.patch('logging.Logger.info') as info:
            self._obj.get_consumer(config)
            info.assert_called_with('Creating consumer %s v%s',
                                    config['consumer'],
                                    mocks.__version__)

    @mock.patch.object(consumer.Consumer, '__init__', side_effect=ImportError)
    def test_get_consumer_with_config_is_none(self, mock_method):
        config = {
            'consumer': 'rejected.consumer.Consumer',
            'config': {'field': 'value',
                       'true': True}
        }
        new_process = self.new_process()
        new_process.get_consumer(config)
        self.assertIsNone(new_process.get_consumer(config))

    @mock.patch.object(consumer.Consumer, '__init__', side_effect=ImportError)
    def test_get_consumer_with_no_config_is_none(self, mock_method):
        config = {'consumer': 'rejected.consumer.Consumer'}
        new_process = self.new_process()
        self.assertIsNone(new_process.get_consumer(config))

    def test_setup_signal_handlers(self):
        """``stop`` is run on the IOLoop by the asyncio signal handler
        rather than directly in a signal handler, where it could interrupt
        ``reset_state`` and have its stop request overwritten.

        """
        self._obj.ioloop = mock.Mock(spec=self.io_loop)
        signals = [mock.call(signal.SIGPROF, self._obj.on_sigprof)]
        with mock.patch('signal.signal') as signal_signal:
            self._obj.setup_sighandlers()
            signal_signal.assert_has_calls(signals, any_order=True)
        for call in signal_signal.call_args_list:
            self.assertNotEqual(call.args[0], signal.SIGABRT)
        add_signal_handler = self._obj.ioloop.asyncio_loop.add_signal_handler
        add_signal_handler.assert_called_once_with(
            signal.SIGABRT, self._obj.stop, signal.SIGABRT)

    def mock_setup(self, new_process=None, side_effect=None):
        with mock.patch('signal.signal', side_effect=side_effect):
            with mock.patch('rejected.utils.import_consumer',
                            return_value=(mock.Mock, None)):
                if not new_process:
                    new_process = self.new_process(self.mock_args)
                    self.setup_process(new_process)

                new_process.measurement = mock.Mock()
                return new_process

    def test_setup_stats_queue(self):
        mock_process = self.mock_setup()
        self.assertEqual(mock_process.stats_queue,
                         self.mock_args['stats_queue'])

    def test_setup_consumer_name(self):
        mock_process = self.mock_setup()
        self.assertEqual(mock_process.stats_queue,
                         self.mock_args['stats_queue'])

    def test_setup_config(self):
        mock_process = self.mock_setup()
        config = self.config['Consumers']['MockConsumer']
        self.assertEqual(mock_process.consumer_config, config)

    def test_setup_config_queue_name(self):
        mock_process = self.mock_setup()
        self.assertEqual(mock_process.queue_name,
                         self.config['Consumers']['MockConsumer']['queue'])

    def test_setup_config_no_ack(self):
        mock_process = self.mock_setup()
        self.assertEqual(mock_process.no_ack,
                         not self.config['Consumers']['MockConsumer']['ack'])

    def test_setup_max_error_count(self):
        mock_process = self.mock_setup()
        self.assertEqual(
            mock_process.max_error_count,
            self.config['Consumers']['MockConsumer']['max_errors'])

    def test_setup_prefetch_count_no_config(self):
        args = copy.deepcopy(self.mock_args)
        del args['config']['Consumers']['MockConsumer']['qos_prefetch']
        mock_process = self.new_process(args)
        self.setup_process(mock_process)
        self.assertEqual(mock_process.qos_prefetch,
                         process.Process.QOS_PREFETCH_COUNT)

    def test_setup_prefetch_count_with_config(self):
        mock_process = self.mock_setup()
        self.assertEqual(
            mock_process.qos_prefetch,
            self.config['Consumers']['MockConsumer']['qos_prefetch'])

    def test_setup_with_ssl_connection(self):
        self.mock_args['consumer_name'] = 'MockConsumer3'
        mock_process = self.mock_setup()

        conn = mock_process.connections['MockRemoteSSLConnection'].connection
        self.assertTrue(bool(conn.params.ssl_options))

    def test_setup_with_non_ssl_connection(self):
        self.mock_args['consumer_name'] = 'MockConsumer2'
        mock_process = self.mock_setup()

        conn = mock_process.connections['MockRemoteConnection'].connection
        self.assertFalse(bool(conn.params.ssl_options))

    def test_is_idle_state_processing(self):
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_idle)

    def test_is_running_state_processing(self):
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertTrue(self._obj.is_running)

    def test_is_shutting_down_state_processing(self):
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_shutting_down)

    def test_is_stopped_state_processing(self):
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_stopped)

    def test_state_processing_desc(self):
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertEqual(self._obj.state_description,
                         self._obj.STATES[self._obj.STATE_PROCESSING])

    @testing.gen_test
    def test_invoke_consumer_when_channel_is_open(self):
        mock_process = self.mock_setup()
        mock_process.counters[mock_process.CLOSED_ON_COMPLETE] = 5

        # force unhandled exception in "execute"
        mock_process.consumer.execute.side_effect = Exception('blow up!')

        # mimic running process
        mock_process.consumer_lock = locks.Lock()
        mock_process.state = mock_process.STATE_IDLE

        # configure mock conn
        mock_conn = mock.Mock(spec=process.Connection)
        mock_process.connections[mock_conn] = mock_conn
        mock_conn.is_running = True

        mocks.CHANNEL.is_open = True
        mocks.CHANNEL.basic_nack = mock.Mock()
        message = data.Message(mock_conn, mocks.CHANNEL, mocks.METHOD,
                               mocks.PROPERTIES, mocks.BODY, False)

        yield mock_process.invoke_consumer(message)

        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mocks.CHANNEL.basic_nack.call_count, 1)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 5)

    @testing.gen_test
    def test_invoke_consumer_when_channel_is_closed(self):
        mock_process = self.mock_setup()
        mock_process.counters[mock_process.CLOSED_ON_COMPLETE] = 5

        # force unhandled exception in "execute"
        mock_process.consumer.execute.side_effect = Exception('blow up!')

        # mimic running process
        mock_process.consumer_lock = locks.Lock()
        mock_process.state = mock_process.STATE_IDLE

        # configure mock conn
        mock_conn = mock.Mock(spec=process.Connection)
        mock_process.connections[mock_conn] = mock_conn
        mock_conn.is_running = True

        mocks.CHANNEL.is_open = False
        mocks.CHANNEL.basic_nack = mock.Mock()
        message = data.Message(mock_conn, mocks.CHANNEL, mocks.METHOD,
                               mocks.PROPERTIES, mocks.BODY, False)

        yield mock_process.invoke_consumer(message)

        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mocks.CHANNEL.basic_nack.call_count, 0)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 6)

    def test_ack_message_when_channel_is_open(self):
        mock_process = self.mock_setup()
        mock_process.counters[mock_process.CLOSED_ON_COMPLETE] = 5

        # configure mock conn
        mock_conn = mock.Mock(spec=process.Connection)
        mock_process.connections[mock_conn] = mock_conn
        mock_conn.is_running = True

        mocks.CHANNEL.is_open = True
        mocks.CHANNEL.basic_ack = mock.Mock()
        message = data.Message(mock_conn, mocks.CHANNEL, mocks.METHOD,
                               mocks.PROPERTIES, mocks.BODY, False)

        mock_process.ack_message(message)

        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mocks.CHANNEL.basic_ack.call_count, 1)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 5)

    def test_ack_message_when_channel_is_closed(self):
        mock_process = self.mock_setup()
        mock_process.counters[mock_process.CLOSED_ON_COMPLETE] = 5

        # configure mock conn
        mock_conn = mock.Mock(spec=process.Connection)
        mock_process.connections[mock_conn] = mock_conn
        mock_conn.is_running = True

        mocks.CHANNEL.is_open = False
        mocks.CHANNEL.basic_ack = mock.Mock()
        message = data.Message(mock_conn, mocks.CHANNEL, mocks.METHOD,
                               mocks.PROPERTIES, mocks.BODY, False)

        mock_process.ack_message(message)

        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mocks.CHANNEL.basic_ack.call_count, 0)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 6)

    def test_reject_after_reset_state_nacks_without_measurement(self):
        mock_process = self.mock_setup()
        mock_process.measurement = None
        mock_conn = mock.Mock(spec=process.Connection)
        mock_process.connections[mock_conn] = mock_conn
        mock_conn.is_running = False

        mocks.CHANNEL.is_open = True
        mocks.CHANNEL.basic_nack = mock.Mock()
        message = data.Message(mock_conn, mocks.CHANNEL, mocks.METHOD,
                               mocks.PROPERTIES, mocks.BODY, False)

        mock_process.reject(message, True)

        self.assertEqual(mocks.CHANNEL.basic_nack.call_count, 1)
        self.assertEqual(mocks.CHANNEL.basic_nack.call_args,
                         mock.call(delivery_tag=mocks.METHOD.delivery_tag,
                                   requeue=True))
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 0)

    def test_reject_in_auto_ack_mode_logs_and_returns(self):
        """RabbitMQ has already acknowledged a message delivered in
        auto-ack mode, so there is nothing to nack and ``reject`` must
        not raise, or ``on_processed`` never resets the state.

        """
        mock_process = self.mock_setup()
        self.auto_ack()
        mock_process.measurement = None
        channel = mock.Mock()
        channel.is_open = True
        message = self.new_message(channel)
        mock_process.reject(message, True)
        self.assertEqual(channel.basic_nack.call_count, 0)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 0)

    def test_stop_consumer_returns_shutdown_result(self):
        self._obj.consumer = mock.Mock()
        self._obj.consumer.shutdown.return_value = mock.sentinel.result
        self.assertIs(self._obj.stop_consumer(), mock.sentinel.result)

    def test_stop_consumer_without_shutdown_method(self):
        self._obj.consumer = object()
        self.assertIsNone(self._obj.stop_consumer())

    def stop_ioloop_setup(self, shutdown):
        """Prepare the process to call ``on_ready_to_stop``.

        :param shutdown: the callable to use as the consumer's shutdown
        :returns: the mock that stands in for ``IOLoop.stop``

        """
        self._obj.consumer = mock.Mock()
        self._obj.consumer.shutdown = shutdown
        self._obj.ioloop = mock.Mock(spec=self.io_loop)
        self._obj.ioloop.add_future.side_effect = self.io_loop.add_future
        self._obj.set_state(self._obj.STATE_SHUTTING_DOWN)
        patcher = mock.patch('rejected.process.signal.signal')
        patcher.start()
        self.addCleanup(patcher.stop)
        return self._obj.ioloop.stop

    @gen.coroutine
    def wait_for_ioloop_stop(self, stop):
        """Yield to the IOLoop until ``stop`` is called or a second passes.

        :param mock.Mock stop: the mock standing in for ``IOLoop.stop``

        """
        deadline = self.io_loop.time() + 1
        while not stop.called and self.io_loop.time() < deadline:
            yield gen.moment

    def test_on_ready_to_stop_with_synchronous_shutdown(self):
        stop = self.stop_ioloop_setup(mock.Mock(return_value=None))
        self._obj.on_ready_to_stop()
        self.assertEqual(self._obj.consumer.shutdown.call_count, 1)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    @testing.gen_test
    def test_on_ready_to_stop_waits_for_future_shutdown(self):
        future = concurrent.Future()
        stop = self.stop_ioloop_setup(mock.Mock(return_value=future))
        self._obj.on_ready_to_stop()
        self.assertEqual(stop.call_count, 0)
        self.assertTrue(self._obj.is_shutting_down)
        future.set_result(None)
        yield self.wait_for_ioloop_stop(stop)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    @testing.gen_test
    def test_on_ready_to_stop_waits_for_coroutine_shutdown(self):
        finished = locks.Event()

        @gen.coroutine
        def shutdown():
            yield finished.wait()

        stop = self.stop_ioloop_setup(shutdown)
        self._obj.on_ready_to_stop()
        yield gen.moment
        self.assertEqual(stop.call_count, 0)
        self.assertTrue(self._obj.is_shutting_down)
        finished.set()
        yield self.wait_for_ioloop_stop(stop)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    @testing.gen_test
    def test_on_ready_to_stop_ignores_reentry_while_shutdown_pending(self):
        future = concurrent.Future()
        stop = self.stop_ioloop_setup(mock.Mock(return_value=future))
        self._obj.on_ready_to_stop()
        self._obj.on_ready_to_stop()
        self.assertEqual(self._obj.consumer.shutdown.call_count, 1)
        self.assertEqual(stop.call_count, 0)
        future.set_result(None)
        yield self.wait_for_ioloop_stop(stop)
        self.assertEqual(self._obj.consumer.shutdown.call_count, 1)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    def test_on_ready_to_stop_ignores_reentry_after_stopped(self):
        stop = self.stop_ioloop_setup(mock.Mock(return_value=None))
        self._obj.on_ready_to_stop()
        self._obj.on_ready_to_stop()
        self.assertEqual(self._obj.consumer.shutdown.call_count, 1)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    @testing.gen_test
    def test_on_ready_to_stop_stops_when_shutdown_raises(self):
        future = concurrent.Future()
        stop = self.stop_ioloop_setup(mock.Mock(return_value=future))
        self._obj.on_ready_to_stop()
        future.set_exception(RuntimeError('flush failed'))
        yield self.wait_for_ioloop_stop(stop)
        self.assertEqual(stop.call_count, 1)
        self.assertTrue(self._obj.is_stopped)

    def stop_setup(self, state):
        """Prepare a process with a single open, consuming mock connection.

        :param int state: the state to place the process in
        :returns: the process and the mock connection

        """
        # setup() creates real connections that would otherwise try to
        # reach a broker from the IOLoop and report failures mid-test
        patcher = mock.patch(
            'rejected.process.tornado_connection.TornadoConnection')
        patcher.start()
        self.addCleanup(patcher.stop)
        mock_process = self.mock_setup()
        mock_process.consumer_lock = locks.Lock()
        mock_conn = mock.Mock(spec=process.Connection)
        mock_conn.channel = mock.Mock()
        mock_conn.is_running = True
        mock_conn.is_closed = False
        mock_conn.is_cancelling = False
        mock_process.connections['MockConnection'] = mock_conn
        mock_process.state = state
        return mock_process, mock_conn

    def auto_ack(self):
        """Put every process in auto-ack mode for the rest of the test.
        The consumer configuration is shared between tests, so the
        ``no_ack`` property is patched rather than the configuration.

        """
        patcher = mock.patch.object(process.Process, 'no_ack',
                                    new_callable=mock.PropertyMock,
                                    return_value=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def new_message(self, channel=None):
        """Create a message delivered on the ``MockConnection`` connection.

        :param mock.Mock channel: the channel the message was delivered on
        :rtype: rejected.data.Message

        """
        if channel is None:
            channel = mock.Mock()
            channel.is_open = True
        return data.Message('MockConnection', channel, mocks.METHOD,
                            mocks.PROPERTIES, mocks.BODY, False)

    def test_stop_while_processing_leaves_connections_open(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_PROCESSING)
        with mock.patch('rejected.process.signal.siginterrupt'):
            mock_process.stop(signal.SIGTERM)
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.stop_consuming.call_count, 1)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

    def test_stop_while_idle_shuts_down_connections(self):
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        mock_process.stop(signal.SIGABRT)
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.stop_consuming.call_count, 0)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    def test_reset_state_after_stop_requested_shuts_down_connections(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.reset_state()
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    def test_reset_state_after_stop_requested_waits_for_cancel_ok(self):
        """Deliveries can still arrive until RabbitMQ confirms the cancel,
        so the connections stay open until then.

        """
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_conn.is_cancelling = True
        mock_process.reset_state()
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.shutdown.call_count, 0)
        mock_conn.is_cancelling = False
        mock_process.on_consumer_cancelled('MockConnection')
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    def test_on_consumer_cancelled_while_processing_waits(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.active_message = self.new_message()
        mock_process.on_consumer_cancelled('MockConnection')
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

    def test_connection_closed_while_processing_after_stop_waits(self):
        """Losing the connection after a stop request must not stop the
        IOLoop while the consumer is still processing a message.

        """
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.active_message = self.new_message()
        mock_conn.is_running = False
        mock_conn.is_closed = True
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            mock_process.on_connection_closed('MockConnection')
            self.assertEqual(ready.call_count, 0)
            self.assertTrue(mock_process.is_waiting_to_shutdown)
            self.assertEqual(mock_conn.connect.call_count, 0)
            mock_process.reset_state()
            self.assertEqual(ready.call_count, 1)
        self.assertTrue(mock_process.is_shutting_down)

    def test_connection_failure_while_processing_after_stop_waits(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.active_message = self.new_message()
        mock_conn.is_running = False
        mock_conn.is_closed = True
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            mock_process.on_connection_failure('MockConnection')
            self.assertEqual(ready.call_count, 0)
            self.assertTrue(mock_process.is_waiting_to_shutdown)
            mock_process.reset_state()
            self.assertEqual(ready.call_count, 1)
        self.assertTrue(mock_process.is_shutting_down)

    def test_finish_stop_request_with_open_connection_waits_for_close(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            mock_process.reset_state()
            self.assertEqual(mock_conn.shutdown.call_count, 1)
            self.assertEqual(ready.call_count, 0)
            mock_conn.is_closed = True
            mock_process.on_connection_closed('MockConnection')
            self.assertEqual(ready.call_count, 1)

    def test_on_consumer_cancelled_while_idle_does_nothing(self):
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        mock_process.on_consumer_cancelled('MockConnection')
        self.assertTrue(mock_process.is_idle)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

    def test_reset_state_after_stop_requested_requeues_pending(self):
        """Messages prefetched before the stop was requested are requeued
        while the channel they were delivered on is still open.

        """
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.measurement = None
        first, second = self.new_message(), self.new_message()
        mock_process.pending.extend([first, second])
        mock_process.reset_state()
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(len(mock_process.pending), 0)
        for message in (first, second):
            message.channel.basic_nack.assert_called_once_with(
                delivery_tag=message.delivery_tag, requeue=True)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    def test_reset_state_after_stop_requested_keeps_pending_auto_ack(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        self.auto_ack()
        mock_process.measurement = None
        message = self.new_message()
        mock_process.pending.append(message)
        mock_process.reset_state()
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(list(mock_process.pending), [message])
        self.assertEqual(message.channel.basic_nack.call_count, 0)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

    @testing.gen_test
    def test_pending_auto_ack_messages_are_processed_before_shutdown(self):
        """RabbitMQ has already acknowledged messages delivered in auto-ack
        mode, so those that arrive while a stop is pending must be processed
        rather than rejected and lost.

        """
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        self.auto_ack()
        mock_process.ioloop = self.io_loop
        processed = []

        @gen.coroutine
        def execute(message, _measurement):
            processed.append(message)
            if len(processed) == 1:
                mock_process.stop(signal.SIGABRT)
                mock_conn.is_cancelling = True
                # Deliveries already on the wire arrive while the first
                # message is still being processed
                for _ in range(2):
                    mock_process.on_delivery(
                        'MockConnection', message.channel, mocks.METHOD,
                        mocks.PROPERTIES, mocks.BODY)
            raise gen.Return(data.MESSAGE_ACK)

        mock_process.consumer.execute.side_effect = execute
        yield mock_process.invoke_consumer(self.new_message())
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.stop_consuming.call_count, 1)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

        # The pending messages are processed on later IOLoop iterations
        for _ in range(20):
            if len(processed) == 3:
                break
            yield gen.sleep(0.01)
        self.assertEqual(len(processed), 3)
        self.assertEqual(len(mock_process.pending), 0)
        self.assertEqual(processed[0].channel.basic_nack.call_count, 0)

        # RabbitMQ has not confirmed the cancel yet, so more deliveries can
        # still arrive and the connections must stay open
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.shutdown.call_count, 0)
        mock_process.on_delivery(
            'MockConnection', processed[0].channel, mocks.METHOD,
            mocks.PROPERTIES, mocks.BODY)
        for _ in range(20):
            if len(processed) == 4:
                break
            yield gen.sleep(0.01)
        self.assertEqual(len(processed), 4)
        self.assertTrue(mock_process.is_waiting_to_shutdown)

        mock_conn.is_cancelling = False
        mock_process.on_consumer_cancelled('MockConnection')
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    @testing.gen_test
    def test_connection_lost_mid_message_still_drains_auto_ack(self):
        """When the connection drops after a stop request, the in-flight
        message and any pending auto-ack messages are still processed
        before the process stops, and the process stops itself because no
        connection close callback is still to come.

        """
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        self.auto_ack()
        mock_process.ioloop = self.io_loop
        processed = []
        ready = mock.patch.object(mock_process, 'on_ready_to_stop')
        ready_to_stop = ready.start()
        self.addCleanup(ready.stop)

        @gen.coroutine
        def execute(message, _measurement):
            processed.append(message)
            if len(processed) == 1:
                mock_process.stop(signal.SIGABRT)
                mock_process.on_delivery(
                    'MockConnection', message.channel, mocks.METHOD,
                    mocks.PROPERTIES, mocks.BODY)
                mock_conn.is_running = False
                mock_conn.is_connecting = False
                mock_conn.is_closed = True
                mock_process.on_connection_closed('MockConnection')
                processed.append(('closed', ready_to_stop.call_count))
            raise gen.Return(data.MESSAGE_ACK)

        mock_process.consumer.execute.side_effect = execute
        yield mock_process.invoke_consumer(self.new_message())
        for _ in range(20):
            if ready_to_stop.call_count:
                break
            yield gen.sleep(0.01)
        self.assertEqual(processed[1], ('closed', 0))
        self.assertEqual(mock_process.consumer.execute.call_count, 2)
        self.assertEqual(len(mock_process.pending), 0)
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(ready_to_stop.call_count, 1)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

    @testing.gen_test
    def test_requeued_auto_ack_message_does_not_block_stop(self):
        """A consumer that requeues, drops, or fails a message in auto-ack
        mode must still let the process reset its state, otherwise a stop
        waits forever for a message that has already finished.

        """
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        self.auto_ack()
        mock_process.ioloop = self.io_loop

        @gen.coroutine
        def execute(_message, _measurement):
            mock_process.stop(signal.SIGABRT)
            raise gen.Return(data.MESSAGE_REQUEUE)

        mock_process.consumer.execute.side_effect = execute
        message = self.new_message()
        yield mock_process.invoke_consumer(message)
        self.assertIsNone(mock_process.active_message)
        self.assertEqual(message.channel.basic_nack.call_count, 0)
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    @testing.gen_test
    def test_pending_message_is_not_claimed_while_another_is_active(self):
        """The drain scheduled when a message finishes must not remove the
        next pending message if a newer delivery has already started. The
        removed message would wait on the consumer lock where a stop can
        not see it, and in auto-ack mode would be dropped once the active
        message finished and the connections were closed.

        """
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        self.auto_ack()
        mock_process.ioloop = self.io_loop
        processed, results = [], []

        def execute(message, _measurement):
            processed.append(message)
            results.append(concurrent.Future())
            return results[-1]

        channel = mock.Mock()
        channel.is_open = True

        def deliver(body):
            mock_process.on_delivery('MockConnection', channel, mocks.METHOD,
                                     mocks.PROPERTIES, body)

        def bodies(messages):
            return [message.body for message in messages]

        mock_process.consumer.execute.side_effect = execute

        # The first message is being processed when the second arrives,
        # so the second is pending
        invoked = mock_process.invoke_consumer(self.new_message(channel))
        deliver('second')
        self.assertEqual(bodies(mock_process.pending), ['second'])

        # Finishing the first message schedules the drain of the pending
        # message. The third message is delivered on the same IOLoop
        # iteration, before the drain callback runs, and starts first.
        results[0].set_result(data.MESSAGE_ACK)
        self.io_loop.add_callback(deliver, 'third')
        yield invoked
        yield gen.moment
        self.assertEqual(mock_process.active_message.body, 'third')
        self.assertEqual(len(processed), 2)

        # The drain must leave the second message pending where a stop
        # request can see it
        for _ in range(5):
            yield gen.moment
        self.assertEqual(bodies(mock_process.pending), ['second'])

        mock_process.stop(signal.SIGABRT)
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        results[1].set_result(data.MESSAGE_ACK)
        for _ in range(20):
            if len(processed) == 3:
                break
            yield gen.sleep(0.01)
        self.assertEqual(bodies(processed)[1:], ['third', 'second'])
        self.assertTrue(mock_process.is_waiting_to_shutdown)
        self.assertEqual(mock_conn.shutdown.call_count, 0)

        results[2].set_result(data.MESSAGE_ACK)
        for _ in range(20):
            if mock_conn.shutdown.call_count:
                break
            yield gen.sleep(0.01)
        self.assertEqual(len(mock_process.pending), 0)
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    @testing.gen_test
    def test_pending_auto_ack_message_during_shutdown_is_dropped(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_SHUTTING_DOWN)
        self.auto_ack()
        mock_conn.is_running = False
        mock_conn.is_connecting = False
        mock_conn.is_closed = True
        mock_process.measurement = None
        message = self.new_message()
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            yield mock_process.invoke_consumer(message)
            self.assertEqual(ready.call_count, 1)
        self.assertEqual(mock_process.consumer.execute.call_count, 0)
        self.assertEqual(message.channel.basic_nack.call_count, 0)

    @testing.gen_test
    def test_in_flight_message_completes_before_connections_shut_down(self):
        """A stop that arrives mid-message must not close the channel until
        the consumer has published and the message has been acked.

        """
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        channel = mock.Mock()
        channel.is_open = True
        events = []

        @gen.coroutine
        def execute(_message, _measurement):
            mock_process.stop(signal.SIGABRT)
            events.append(('stop', mock_conn.shutdown.call_count))
            channel.basic_publish(exchange='', routing_key='key', body='')
            events.append(('publish', mock_conn.shutdown.call_count))
            raise gen.Return(data.MESSAGE_ACK)

        mock_process.consumer.execute.side_effect = execute
        yield mock_process.invoke_consumer(self.new_message(channel))

        self.assertEqual(events, [('stop', 0), ('publish', 0)])
        self.assertEqual(mock_conn.stop_consuming.call_count, 1)
        self.assertEqual(channel.basic_publish.call_count, 1)
        self.assertEqual(channel.basic_ack.call_count, 1)
        self.assertEqual(mock_conn.shutdown.call_count, 1)
        self.assertTrue(mock_process.is_shutting_down)

    @testing.gen_test
    def test_pending_message_during_shutdown_waits_for_connections(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_SHUTTING_DOWN)
        mock_conn.is_running = False
        mock_conn.is_connecting = False
        mock_process.measurement = None
        message = self.new_message()
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            yield mock_process.invoke_consumer(message)
            self.assertEqual(ready.call_count, 0)
            mock_conn.is_closed = True
            mock_process.on_connection_closed('MockConnection')
            self.assertEqual(ready.call_count, 1)
        # The connection is shutting down but the channel is still open, so
        # the message is nacked rather than being counted as closed
        self.assertEqual(message.channel.basic_nack.call_count, 1)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 0)

    @testing.gen_test
    def test_pending_message_during_shutdown_with_closed_channel(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_SHUTTING_DOWN)
        mock_conn.is_running = False
        mock_conn.is_connecting = False
        mock_process.measurement = None
        channel = mock.Mock()
        channel.is_open = False
        message = self.new_message(channel)
        with mock.patch.object(mock_process, 'on_ready_to_stop'):
            yield mock_process.invoke_consumer(message)
        self.assertEqual(channel.basic_nack.call_count, 0)
        self.assertEqual(
            mock_process.counters[mock_process.CLOSED_ON_COMPLETE], 1)

    @testing.gen_test
    def test_pending_message_during_shutdown_with_closed_connections(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_SHUTTING_DOWN)
        mock_conn.is_running = False
        mock_conn.is_closed = True
        with mock.patch.object(mock_process, 'on_ready_to_stop') as ready:
            yield mock_process.invoke_consumer(self.new_message())
            self.assertEqual(ready.call_count, 1)

    def test_shutdown_connections_includes_connecting_connection(self):
        """A connection that is reopening its channel is connecting rather
        than running, and must be shut down too or the process never sees
        every connection close.

        """
        mock_process, running = self.stop_setup(process.Process.STATE_IDLE)
        connecting = mock.Mock(spec=process.Connection)
        connecting.is_running = False
        connecting.is_connecting = True
        connecting.is_closed = False
        closed = mock.Mock(spec=process.Connection)
        closed.is_running = False
        closed.is_connecting = False
        closed.is_closed = True
        mock_process.connections['Connecting'] = connecting
        mock_process.connections['Closed'] = closed
        mock_process.shutdown_connections()
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(running.shutdown.call_count, 1)
        self.assertEqual(connecting.shutdown.call_count, 1)
        self.assertEqual(closed.shutdown.call_count, 0)

    def test_on_connection_ready_while_shutting_down_closes_connection(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_SHUTTING_DOWN)
        mock_conn.is_idle = True
        mock_process.on_connection_ready('MockConnection')
        self.assertEqual(mock_conn.shutdown.call_count, 1)
        self.assertEqual(mock_conn.consume.call_count, 0)
        self.assertTrue(mock_process.is_shutting_down)

    def test_on_connection_ready_while_stop_requested_does_not_consume(self):
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_process.active_message = self.new_message()
        mock_conn.is_idle = True
        mock_process.on_connection_ready('MockConnection')
        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mock_conn.consume.call_count, 0)
        self.assertTrue(mock_process.is_waiting_to_shutdown)

    def test_on_connection_ready_while_stop_requested_finishes_stop(self):
        """A channel lost while waiting for Basic.CancelOk takes the
        cancel with it, so the stop completes once the connection is
        ready again rather than waiting forever.

        """
        mock_process, mock_conn = self.stop_setup(
            process.Process.STATE_STOP_REQUESTED)
        mock_conn.is_idle = True
        mock_process.on_connection_ready('MockConnection')
        self.assertEqual(mock_conn.consume.call_count, 0)
        self.assertTrue(mock_process.is_shutting_down)
        self.assertEqual(mock_conn.shutdown.call_count, 1)

    def test_on_connection_ready_while_idle_consumes(self):
        mock_process, mock_conn = self.stop_setup(process.Process.STATE_IDLE)
        mock_conn.is_idle = True
        mock_conn.should_consume = True
        mock_process.on_connection_ready('MockConnection')
        self.assertEqual(mock_conn.shutdown.call_count, 0)
        self.assertEqual(mock_conn.consume.call_count, 1)


class TestConnection(testing.AsyncTestCase):

    def setUp(self):
        super(TestConnection, self).setUp()
        patcher = mock.patch(
            'rejected.process.tornado_connection.TornadoConnection')
        self.tornado_connection = patcher.start()
        self.addCleanup(patcher.stop)
        self.callbacks = mock.Mock()
        self._obj = process.Connection(
            'MockConnection',
            TestProcess.config['Connections']['MockConnection'],
            'MockConsumer', True, False, self.io_loop, self.callbacks)

    def test_connection_starts_connecting_without_channel(self):
        self.assertTrue(self._obj.is_connecting)
        self.assertIsNone(self._obj.channel)

    def test_shutdown_while_connecting_closes_connection(self):
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)
        self.assertEqual(
            self.tornado_connection.return_value.close.call_count, 1)

    def test_shutdown_while_connecting_tolerates_closing_connection(self):
        self.tornado_connection.return_value.close.side_effect = \
            exceptions.ConnectionWrongStateError('closing')
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)

    def test_shutdown_while_reopening_channel_closes_connection(self):
        """After the broker closes the channel, the channel attribute is
        gone and the connection is connecting again.

        """
        self._obj.set_state(self._obj.STATE_ACTIVE)
        self._obj.channel = mock.Mock()
        self._obj.on_channel_closed(
            self._obj.channel, exceptions.ChannelClosedByBroker(406, 'gone'))
        self.assertTrue(self._obj.is_connecting)
        self.assertFalse(hasattr(self._obj, 'channel'))
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)
        self.assertEqual(
            self.tornado_connection.return_value.close.call_count, 1)

    def test_closed_while_shutting_down_reports_closed(self):
        self._obj.shutdown()
        self._obj.on_closed(self.tornado_connection.return_value, 'bye')
        self.assertTrue(self._obj.is_closed)
        self.assertEqual(self.callbacks.on_closed.call_count, 1)

    def test_open_error_while_shutting_down_reports_failure(self):
        self._obj.shutdown()
        self._obj.on_open_error(self.tornado_connection.return_value, 'bye')
        self.assertTrue(self._obj.is_closed)
        self.assertEqual(self.callbacks.on_connection_failure.call_count, 1)

    def test_shutdown_while_idle_closes_channel(self):
        self._obj.set_state(self._obj.STATE_IDLE)
        self._obj.channel = mock.Mock()
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)
        self.assertEqual(self._obj.channel.close.call_count, 1)
        self.assertEqual(
            self.tornado_connection.return_value.close.call_count, 0)

    def test_shutdown_while_active_sends_basic_cancel(self):
        self._obj.set_state(self._obj.STATE_ACTIVE)
        self._obj.channel = mock.Mock()
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)
        self._obj.channel.basic_cancel.assert_called_once_with(
            consumer_tag=self._obj.consumer_tag,
            callback=self._obj.on_consumer_cancelled)
        self.assertEqual(self._obj.channel.close.call_count, 0)

    def test_stop_consuming_keeps_channel_open(self):
        self._obj.set_state(self._obj.STATE_ACTIVE)
        self._obj.channel = mock.Mock()
        self.assertFalse(self._obj.is_cancelling)
        self._obj.stop_consuming()
        self.assertTrue(self._obj.is_idle)
        self.assertTrue(self._obj.is_cancelling)
        self._obj.channel.basic_cancel.assert_called_once_with(
            consumer_tag=self._obj.consumer_tag,
            callback=self._obj.on_consumer_cancel_ok)
        self.assertEqual(self.callbacks.on_consumer_cancelled.call_count, 0)
        self._obj.on_consumer_cancel_ok(mock.Mock())
        self.assertTrue(self._obj.is_idle)
        self.assertFalse(self._obj.is_cancelling)
        self.callbacks.on_consumer_cancelled.assert_called_once_with(
            'MockConnection')
        self.assertEqual(self._obj.channel.close.call_count, 0)
        # shutdown closes the channel instead of cancelling a second time
        self._obj.shutdown()
        self.assertTrue(self._obj.is_shutting_down)
        self.assertEqual(self._obj.channel.basic_cancel.call_count, 1)
        self.assertEqual(self._obj.channel.close.call_count, 1)

    def test_stop_consuming_while_not_active_does_nothing(self):
        self._obj.set_state(self._obj.STATE_IDLE)
        self._obj.channel = mock.Mock()
        self._obj.stop_consuming()
        self.assertTrue(self._obj.is_idle)
        self.assertEqual(self._obj.channel.basic_cancel.call_count, 0)

    def test_channel_closed_while_cancelling_clears_cancelling(self):
        """The cancel is lost with the channel, so the process must not
        wait for a Basic.CancelOk that will never arrive.

        """
        self._obj.set_state(self._obj.STATE_ACTIVE)
        self._obj.channel = mock.Mock()
        self._obj.stop_consuming()
        self.assertTrue(self._obj.is_cancelling)
        self._obj.on_channel_closed(
            self._obj.channel, exceptions.ChannelClosedByBroker(406, 'gone'))
        self.assertFalse(self._obj.is_cancelling)
        self.assertTrue(self._obj.is_connecting)
        self._obj.on_channel_open(mock.Mock())
        self.assertTrue(self._obj.is_idle)
        self.assertFalse(self._obj.is_cancelling)
