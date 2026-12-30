"""Tests for rejected.process"""

import asyncio
import copy
import datetime
import signal
import sys
import time
import typing
import unittest
import warnings
from unittest import mock

from rejected import (
    __version__,
    codecs,
    consumer,
    exceptions,
    log,
    models,
    process,
)
from rejected import config as config_module
from rejected import connection as connection_mod

from . import mocks, test_state

# Raw config dict for building pydantic Config objects
_CONFIG_RAW: dict[str, typing.Any] = {
    'stats': {'statsd': {'enabled': False}},
    'Connections': {
        'MockConnection': {
            'host': 'localhost',
            'port': 5672,
            'user': 'guest',
            'pass': 'guest',
            'vhost': '/',
        },
        'MockRemoteConnection': {
            'host': 'remotehost',
            'port': 5672,
            'user': 'guest',
            'pass': 'guest',
            'vhost': '/',
        },
        'MockRemoteSSLConnection': {
            'host': 'remotehost',
            'port': 5672,
            'user': 'guest',
            'pass': 'guest',
            'vhost': '/',
            'ssl_options': {'protocol': 2},
        },
    },
    'Consumers': {
        'MockConsumer': {
            'consumer': 'tests.mocks.MockConsumer',
            'connections': ['MockConnection'],
            'config': {'test_value': True, 'num_value': 100},
            'max_errors': 10,
            'qos_prefetch': 5,
            'ack': True,
            'queue': 'mock_queue',
        },
        'MockConsumer2': {
            'consumer': 'mock_consumer.MockConsumer',
            'connections': ['MockConnection', 'MockRemoteConnection'],
            'config': {'num_value': 50},
            'queue': 'mock_you',
        },
        'MockConsumer3': {
            'consumer': 'mock_consumer.MockConsumer',
            'connections': ['MockRemoteSSLConnection'],
            'config': {'num_value': 50},
            'queue': 'mock_you2',
        },
    },
}


def _make_config(
    raw: dict[str, typing.Any] | None = None,
) -> config_module.Config:
    return config_module.Config.model_validate(raw or _CONFIG_RAW)


def _make_message(
    delivery_tag: int | None = 1,
    redelivered: bool = False,
    returned: bool = False,
) -> models.Message:
    return models.Message(
        delivery_tag=delivery_tag,
        exchange='exchange',
        routing_key='routing_key',
        body='{"qux": true}',
        app_id='bar',
        content_encoding=None,
        content_type='application/json',
        correlation_id='c123',
        delivery_mode=2,
        expiration='32768',
        headers={'foo': 'bar'},
        message_id='mid123',
        type='test',
        priority=5,
        redelivered=redelivered,
        reply_to='rtrk',
        returned=returned,
        timestamp=datetime.datetime.now(tz=datetime.UTC),
        user_id='foo',
    )


def _make_ctx(
    conn: typing.Any = None,
    channel: typing.Any = None,
    message: models.Message | None = None,
) -> models.ProcessingContext:
    if conn is None:
        conn = mock.Mock(spec=connection_mod.Connection)
        conn.name = 'MockConnection'
    return models.ProcessingContext(
        connection=conn,
        channel=channel or mocks.CHANNEL,
        message=message or _make_message(),
    )


def _timings(statsd: mock.Mock, key: str) -> list[float]:
    return [
        c.args[1] for c in statsd.add_timing.call_args_list if c.args[0] == key
    ]


class TestProcess(unittest.IsolatedAsyncioTestCase, test_state.TestState):
    _obj: process.Process
    config: typing.ClassVar[config_module.Config] = _make_config()

    mock_args: typing.ClassVar[dict[str, typing.Any]] = {
        'config': config,
        'consumer_name': 'MockConsumer',
        'stats_queue': 'StatsQueue',
        'logging_config': {},
    }

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._obj = self.new_process()

    async def asyncTearDown(self) -> None:
        del self._obj

    def new_kwargs(
        self, kwargs: dict[str, typing.Any]
    ) -> dict[str, typing.Any]:
        return copy.copy(kwargs)

    def new_process(
        self, kwargs: dict[str, typing.Any] | None = None
    ) -> process.Process:
        with mock.patch('multiprocessing.Process'):
            return process.Process(
                group=None,
                name='MockProcess',
                kwargs=kwargs or self.new_kwargs(self.mock_args),
            )

    def test_app_id(self) -> None:
        self.assertEqual(self._obj.AMQP_APP_ID, f'rejected/{__version__}')

    def test_startup_state(self) -> None:
        p = self.new_process()
        self.assertEqual(p.state, process.Process.STATE_INITIALIZING)

    def test_startup_time(self) -> None:
        mock_time = 123456789.012345
        with mock.patch('time.time', return_value=mock_time):
            p = self.new_process()
            self.assertEqual(p.state_start, mock_time)

    def test_startup_consumer_is_none(self) -> None:
        self.assertIsNone(self.new_process().consumer)

    def test_get_consumer_with_invalid_consumer(self) -> None:
        cfg = _make_config().consumers['MockConsumer2']
        self.assertIsNone(self._obj.get_consumer(cfg))

    def test_get_consumer_version_output(self) -> None:
        cfg = config_module.ConsumerConfig(consumer='tests.mocks.MockConsumer')
        with mock.patch('logging.Logger.info') as info:
            self._obj.get_consumer(cfg)
            info.assert_called_with(
                'Creating consumer %s v%s', cfg.consumer, mocks.__version__
            )

    @mock.patch.object(consumer.Consumer, '__init__', side_effect=ImportError)
    def test_get_consumer_with_config_is_none(self, _mock: mock.Mock) -> None:
        cfg = config_module.ConsumerConfig(
            consumer='rejected.consumer.Consumer',
            config={'field': 'value', 'true': True},
        )
        self.assertIsNone(self.new_process().get_consumer(cfg))

    @mock.patch.object(consumer.Consumer, '__init__', side_effect=ImportError)
    def test_get_consumer_with_no_config_is_none(
        self, _mock: mock.Mock
    ) -> None:
        cfg = config_module.ConsumerConfig(
            consumer='rejected.consumer.Consumer'
        )
        self.assertIsNone(self.new_process().get_consumer(cfg))

    def test_setup_signal_handlers(self) -> None:
        signals = [
            mock.call(signal.SIGPROF, self._obj.on_sigprof),
            mock.call(signal.SIGABRT, self._obj.on_sigabrt),
        ]
        with mock.patch('signal.signal') as signal_signal:
            self._obj.setup_sighandlers()
            signal_signal.assert_has_calls(signals, any_order=True)

    def mock_setup(
        self,
        new_process: process.Process | None = None,
        side_effect: typing.Any = None,
        initialize: mock.AsyncMock | None = None,
    ) -> process.Process:
        """Pass initialize to run it as the consumer's initialize(). Only
        sync tests can pass it: async tests already run inside a loop.

        """
        handle = (
            mock.Mock(return_value=mock.Mock(initialize=initialize))
            if initialize
            else mock.Mock
        )
        with mock.patch('signal.signal', side_effect=side_effect):
            with mock.patch(
                'rejected.utils.import_consumer', return_value=(handle, None)
            ):
                if not new_process:
                    new_process = self.new_process(self.mock_args)
                    self.attach_ioloop(new_process)
                    if initialize:
                        new_process.setup()
                    else:
                        with mock.patch.object(
                            new_process.ioloop, 'run_until_complete'
                        ):
                            new_process.setup()
                return new_process

    def attach_ioloop(self, p: process.Process) -> None:
        """setup() creates real connections bound to the process loop."""
        p.ioloop = asyncio.new_event_loop()
        self.addCleanup(p.ioloop.close)

    def test_create_connections_requires_ioloop(self) -> None:
        """Without a loop pika 1.4 would bind the connect workflow to a
        new loop that never runs, so this must fail loudly instead.

        """
        self.assertIsNone(self._obj.ioloop)
        with self.assertRaises(RuntimeError):
            self._obj.create_connections()
        self.assertEqual(self._obj.connections, {})

    def test_setup_stats_queue(self) -> None:
        p = self.mock_setup()
        self.assertEqual(p.stats_queue, self.mock_args['stats_queue'])

    def test_setup_consumer_name(self) -> None:
        p = self.mock_setup()
        self.assertEqual(p.consumer_name, self.mock_args['consumer_name'])

    def test_setup_config(self) -> None:
        p = self.mock_setup()
        expected = _make_config().consumers['MockConsumer']
        self.assertEqual(p.consumer_config, expected)

    def test_setup_config_queue_name(self) -> None:
        p = self.mock_setup()
        self.assertEqual(
            p.queue_name, _CONFIG_RAW['Consumers']['MockConsumer']['queue']
        )

    def test_setup_config_no_ack(self) -> None:
        p = self.mock_setup()
        self.assertEqual(
            p.no_ack, not _CONFIG_RAW['Consumers']['MockConsumer']['ack']
        )

    def test_setup_max_error_count(self) -> None:
        p = self.mock_setup()
        self.assertEqual(
            p.max_error_count,
            _CONFIG_RAW['Consumers']['MockConsumer']['max_errors'],
        )

    def test_setup_initializes_consumer_once(self) -> None:
        initialize = mock.AsyncMock()
        p = self.mock_setup(initialize=initialize)
        initialize.assert_awaited_once_with()
        self.assertFalse(p.is_stopped)
        self.assertTrue(p.connections)

    def test_setup_ignores_sigprof_during_initialize(self) -> None:
        handlers = []

        async def initialize() -> None:
            handlers.append(signal.getsignal(signal.SIGPROF))

        previous = signal.getsignal(signal.SIGPROF)
        self.addCleanup(signal.signal, signal.SIGPROF, previous)
        handle = mock.Mock(
            return_value=mock.Mock(initialize=mock.AsyncMock(wraps=initialize))
        )
        with mock.patch(
            'rejected.utils.import_consumer', return_value=(handle, None)
        ):
            p = self.new_process(self.mock_args)
            self.attach_ioloop(p)
            with mock.patch.object(p, 'setup_sighandlers'):
                p.setup()
        self.assertEqual(handlers, [signal.SIG_IGN])

    def test_setup_stops_when_initialize_fails(self) -> None:
        with mock.patch.object(
            process.Process, 'error_reporting_send_exception'
        ) as report:
            p = self.mock_setup(
                initialize=mock.AsyncMock(side_effect=RuntimeError('boom'))
            )
        self.assertTrue(p.is_stopped)
        self.assertTrue(p.initialize_failed)
        self.assertFalse(p.connections)
        exc_info = report.call_args.args[0]
        self.assertIsInstance(exc_info[1], exceptions.InitializationError)
        self.assertIsInstance(exc_info[1].__cause__, RuntimeError)

    def test_run_exits_with_code_after_initialize_error(self) -> None:
        p = self.new_process(self.mock_args)
        p.initialize_failed = True
        with (
            mock.patch.object(p, '_run'),
            mock.patch.object(
                process.Process, 'profile_file', new=None, create=True
            ),
        ):
            with self.assertRaises(SystemExit) as raised:
                p.run()
        self.assertEqual(
            raised.exception.code, process.Process.EXIT_INITIALIZE_ERROR
        )

    def test_setup_prefetch_count_no_config(self) -> None:
        raw = copy.deepcopy(_CONFIG_RAW)
        del raw['Consumers']['MockConsumer']['qos_prefetch']
        cfg = _make_config(raw)
        args = {**self.mock_args, 'config': cfg}
        p = self.new_process(args)
        self.attach_ioloop(p)
        p.setup()
        self.assertEqual(p.qos_prefetch, process.Process.QOS_PREFETCH_COUNT)

    def test_setup_prefetch_count_with_config(self) -> None:
        p = self.mock_setup()
        self.assertEqual(
            p.qos_prefetch,
            _CONFIG_RAW['Consumers']['MockConsumer']['qos_prefetch'],
        )

    def test_is_idle_state_processing(self) -> None:
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_idle)

    def test_is_running_state_processing(self) -> None:
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertTrue(self._obj.is_running)

    def test_is_shutting_down_state_processing(self) -> None:
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_shutting_down)

    def test_is_stopped_state_processing(self) -> None:
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertFalse(self._obj.is_stopped)

    def test_state_processing_desc(self) -> None:
        self._obj.state = self._obj.STATE_PROCESSING
        self.assertEqual(
            self._obj.state_description,
            self._obj.STATES[self._obj.STATE_PROCESSING],
        )

    async def test_invoke_consumer_requeues_on_exception(self) -> None:
        p = self.mock_setup()
        p.consumer.execute.side_effect = Exception('blow up!')
        p.state = p.STATE_IDLE

        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        mock_conn.name = 'MockConnection'
        p.connections[mock_conn] = mock_conn

        ctx = _make_ctx(conn=mock_conn)
        mocks.CHANNEL.basic_nack = mock.Mock()

        await p.invoke_consumer(ctx)

        mocks.CHANNEL.basic_nack.assert_called_once()

    async def test_invoke_consumer_shutdown_requeues(self) -> None:
        p = self.mock_setup()
        p.state = p.STATE_SHUTTING_DOWN

        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        mock_conn.name = 'MockConnection'
        p.connections[mock_conn] = mock_conn

        ctx = _make_ctx(conn=mock_conn)
        mocks.CHANNEL.basic_nack = mock.Mock()

        await p.invoke_consumer(ctx)

        mocks.CHANNEL.basic_nack.assert_called_once()

    def test_ack_message_when_connected(self) -> None:
        p = self.mock_setup()
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        p.connections[mock_conn] = mock_conn

        mocks.CHANNEL.basic_ack = mock.Mock()
        ctx = _make_ctx(conn=mock_conn)

        p.ack_message(ctx)

        mocks.CHANNEL.basic_ack.assert_called_once()
        mock_conn.shutdown.assert_not_called()

    def test_ack_message_when_channel_closed(self) -> None:
        """An ack on a closed channel is skipped, and a connection that
        is reconnecting is not shut down.

        """
        p = self.mock_setup()
        channel = mock.Mock(is_open=False)
        ctx = _make_ctx(channel=channel)

        p.ack_message(ctx)

        channel.basic_ack.assert_not_called()
        ctx.connection.shutdown.assert_not_called()
        self.assertTrue(ctx.measurement.tags.get(p.CLOSED_ON_COMPLETE))

    def test_ack_after_reconnect_returns_to_idle(self) -> None:
        """A message that finishes after a reconnect does not raise and
        the process goes back to Idle.

        """
        p = self.mock_setup()
        p.state = p.STATE_PROCESSING
        channel = mock.Mock(is_open=False)
        ctx = _make_ctx(channel=channel)
        ctx.result = models.Result.MESSAGE_ACK

        p.on_processed(ctx)

        channel.basic_ack.assert_not_called()
        self.assertEqual(p.state, p.STATE_IDLE)

    def _process_aged_message(
        self, age: float, key: str = 'message_age', ctx_key: str | None = None
    ) -> tuple[process.Process, mock.Mock]:
        p = self.mock_setup()
        statsd = mock.Mock()
        p.statsd = statsd
        p.consumer._resolve_message_age_key.return_value = key
        message = _make_message().model_copy(
            update={
                'timestamp': datetime.datetime.now(tz=datetime.UTC)
                - datetime.timedelta(seconds=age)
            }
        )
        ctx = _make_ctx(channel=mock.Mock(is_open=True), message=message)
        ctx.message_age_key = ctx_key
        ctx.result = models.Result.MESSAGE_ACK
        p.on_processed(ctx)
        return p, statsd

    def test_on_processed_submits_message_age_to_statsd(self) -> None:
        _p, statsd = self._process_aged_message(5)
        timings = _timings(statsd, 'message_age')
        self.assertEqual(len(timings), 1)
        self.assertAlmostEqual(timings[0], 5, delta=1)

    def test_on_processed_resolves_key_for_unexecuted_message(self) -> None:
        p, statsd = self._process_aged_message(5, 'priority-1.message_age')
        self.assertEqual(len(_timings(statsd, 'priority-1.message_age')), 1)
        self.assertEqual(_timings(statsd, 'message_age'), [])
        p.consumer._resolve_message_age_key.assert_called_once()

    def test_on_processed_message_age_prefers_resolved_key(self) -> None:
        p, statsd = self._process_aged_message(
            5, ctx_key='priority-1.message_age'
        )
        self.assertEqual(len(_timings(statsd, 'priority-1.message_age')), 1)
        self.assertEqual(_timings(statsd, 'message_age'), [])
        p.consumer._resolve_message_age_key.assert_not_called()

    def test_on_processed_message_age_not_a_custom_duration(self) -> None:
        """Prometheus gets message age from its own histogram only."""
        p, _statsd = self._process_aged_message(5)
        self.assertEqual(len(p._message_age_observations), 1)
        self.assertNotIn('message_age', p._custom_durations)

    def test_on_processed_skips_statsd_message_age_from_future(self) -> None:
        p, statsd = self._process_aged_message(-60)
        self.assertEqual(_timings(statsd, 'message_age'), [])
        self.assertEqual(len(p._message_age_observations), 1)

    def test_reject_message_when_connected(self) -> None:
        p = self.mock_setup()
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        p.connections[mock_conn] = mock_conn

        mocks.CHANNEL.basic_nack = mock.Mock()
        ctx = _make_ctx(conn=mock_conn)

        p.reject(ctx, requeue=True)

        mocks.CHANNEL.basic_nack.assert_called_once()
        self.assertTrue(ctx.measurement.tags.get(p.NACKED))
        self.assertTrue(ctx.measurement.tags.get(p.REQUEUED))

    def test_reject_message_when_channel_closed(self) -> None:
        p = self.mock_setup()
        channel = mock.Mock(is_open=False)
        ctx = _make_ctx(channel=channel)

        p.reject(ctx, requeue=True)

        channel.basic_nack.assert_not_called()
        ctx.connection.shutdown.assert_not_called()

    async def test_invoke_consumer_when_stopped_drops(self) -> None:
        """A message scheduled before the process stopped is not given
        to the consumer, and shutdown does not run again.

        """
        p = self.mock_setup()
        p.state = p.STATE_STOPPED
        ctx = _make_ctx(channel=mock.Mock(is_open=True))

        with mock.patch.object(p, 'stop_consumer') as stop_consumer:
            await p.invoke_consumer(ctx)

        p.consumer.execute.assert_not_called()
        stop_consumer.assert_not_called()
        self.assertEqual(p.state, p.STATE_STOPPED)

    async def test_decode_error_pops_in_flight(self) -> None:
        """#70 a decode failure must not leak the in-flight entry."""
        p = self.mock_setup()
        p.state = p.STATE_IDLE
        p.codec = mock.Mock()
        p.codec.decode = mock.AsyncMock(side_effect=codecs.DecodeError('boom'))
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        mock_conn.name = 'MockConnection'
        p.connections[mock_conn] = mock_conn
        ctx = _make_ctx(conn=mock_conn)
        mocks.CHANNEL.basic_nack = mock.Mock()

        await p.invoke_consumer(ctx)

        self.assertEqual(len(p._in_flight), 0)

    async def test_in_flight_keyed_by_connection(self) -> None:
        """#73 same delivery tag on two connections does not collide."""
        p = self.mock_setup()
        p.state = p.STATE_IDLE
        release = asyncio.Event()

        async def execute(ctx: models.ProcessingContext) -> None:
            await release.wait()
            ctx.result = models.Result.MESSAGE_ACK

        p.consumer.execute = execute
        p.codec = None

        conn_a = mock.Mock(spec=connection_mod.Connection)
        conn_a.name, conn_a.is_running = 'a', True
        conn_b = mock.Mock(spec=connection_mod.Connection)
        conn_b.name, conn_b.is_running = 'b', True
        ctx_a = _make_ctx(conn=conn_a, message=_make_message(delivery_tag=1))
        ctx_b = _make_ctx(conn=conn_b, message=_make_message(delivery_tag=1))
        mocks.CHANNEL.basic_ack = mock.Mock()

        t1 = asyncio.ensure_future(p.invoke_consumer(ctx_a))
        t2 = asyncio.ensure_future(p.invoke_consumer(ctx_b))
        await asyncio.sleep(0)
        self.assertEqual(len(p._in_flight), 2)
        release.set()
        await asyncio.gather(t1, t2)
        self.assertEqual(len(p._in_flight), 0)

    async def test_in_flight_keyed_by_channel(self) -> None:
        """Same tag on a replacement channel does not collide."""
        p = self.mock_setup()
        p.state = p.STATE_IDLE
        release_old = asyncio.Event()
        release_new = asyncio.Event()
        old_channel, new_channel = mock.Mock(), mock.Mock()

        async def execute(ctx: models.ProcessingContext) -> None:
            if ctx.channel is old_channel:
                await release_old.wait()
            else:
                await release_new.wait()
            ctx.result = models.Result.MESSAGE_ACK

        p.consumer.execute = execute
        p.codec = None

        conn = mock.Mock(spec=connection_mod.Connection)
        conn.name, conn.is_running = 'a', True
        ctx_old = _make_ctx(
            conn=conn,
            channel=old_channel,
            message=_make_message(delivery_tag=1),
        )
        ctx_new = _make_ctx(
            conn=conn,
            channel=new_channel,
            message=_make_message(delivery_tag=1),
        )

        t1 = asyncio.ensure_future(p.invoke_consumer(ctx_old))
        t2 = asyncio.ensure_future(p.invoke_consumer(ctx_new))
        await asyncio.sleep(0)
        self.assertEqual(len(p._in_flight), 2)
        release_old.set()
        await t1
        self.assertEqual(len(p._in_flight), 1)
        release_new.set()
        await t2
        self.assertEqual(len(p._in_flight), 0)

    def test_stop_while_processing_defers_shutdown(self) -> None:
        """#71 stop() while processing sets STOP_REQUESTED and waits."""
        p = self.mock_setup()
        p.state = p.STATE_PROCESSING
        with mock.patch.object(p, 'shutdown_connections') as sc:
            p.stop()
            sc.assert_not_called()
        self.assertEqual(p.state, p.STATE_STOP_REQUESTED)

    def test_deferred_shutdown_fires_when_in_flight_drains(self) -> None:
        """#71 deferred shutdown runs once the last in-flight drains."""
        p = self.mock_setup()
        p.state = p.STATE_PROCESSING
        p.stop()
        self.assertEqual(p.state, p.STATE_STOP_REQUESTED)

        # invoke_consumer pops the tag from _in_flight before calling
        # on_processed, so the last message finishing leaves it empty.
        ctx = _make_ctx(message=_make_message())
        ctx.result = models.Result.MESSAGE_ACK
        self.assertEqual(len(p._in_flight), 0)
        with mock.patch.object(p, 'shutdown_connections') as sc:
            with mock.patch.object(p, 'ack_message'):
                p.on_processed(ctx)
        sc.assert_called_once()

    def test_stop_while_processing_sets_drain_deadline(self) -> None:
        """stop() while processing limits the wait for in-flight work."""
        p = self.mock_setup()
        p.state = p.STATE_PROCESSING
        with mock.patch.object(p.ioloop, 'call_later') as call_later:
            p.stop()
        call_later.assert_called_once_with(
            p.config.shutdown_timeout, p._on_drain_timeout
        )

    async def test_drain_timeout_cancels_and_shuts_down(self) -> None:
        """A message that never finishes does not block shutdown."""
        p = self.mock_setup()
        p.state = p.STATE_STOP_REQUESTED
        p._schedule(asyncio.Event().wait())
        task = next(iter(p._tasks))
        p._in_flight[('c', 1, 2)] = _make_ctx()
        with (
            mock.patch.object(p, 'shutdown_connections') as sc,
            self.assertLogs('rejected.process', 'WARNING') as logs,
        ):
            p._on_drain_timeout()
        sc.assert_called_once()
        self.assertIn('1 message(s) still in flight', logs.output[0])
        with self.assertRaises(asyncio.CancelledError):
            await task

    def test_drain_timeout_after_drain_is_noop(self) -> None:
        p = self.mock_setup()
        p.state = p.STATE_SHUTTING_DOWN
        with mock.patch.object(p, 'shutdown_connections') as sc:
            p._on_drain_timeout()
        sc.assert_not_called()

    def test_stop_while_processing_cancels_consume(self) -> None:
        """stop() while processing stops deliveries but keeps channels
        open for the in-flight messages.

        """
        p = self.mock_setup()
        conn = mock.Mock(spec=connection_mod.Connection)
        p.connections = {'c': conn}
        p.state = p.STATE_PROCESSING
        p.stop()
        conn.cancel_consume.assert_called_once()
        conn.shutdown.assert_not_called()

    def test_max_messages_drains_in_flight(self) -> None:
        """Reaching max_messages waits for other in-flight messages."""
        p = self.mock_setup()
        p._kwargs['max_messages'] = 1
        p.state = p.STATE_PROCESSING
        p._in_flight[('c', 1, 2)] = _make_ctx()
        ctx = _make_ctx()
        ctx.result = models.Result.MESSAGE_ACK
        with mock.patch.object(p, 'shutdown_connections') as sc:
            p.on_processed(ctx)
            sc.assert_not_called()
            self.assertEqual(p.state, p.STATE_STOP_REQUESTED)
            p._in_flight.clear()
            p.on_processed(ctx)
            sc.assert_called_once()

    def test_error_threshold_drains_in_flight(self) -> None:
        """Too many errors waits for other in-flight messages."""
        p = self.mock_setup()
        p.state = p.STATE_PROCESSING
        p._in_flight[('c', 1, 2)] = _make_ctx()
        p._error_count = p.max_error_count
        p.last_failure = time.time()
        with mock.patch.object(p, 'shutdown_connections') as sc:
            p._on_processing_error()
            sc.assert_not_called()
        self.assertEqual(p.state, p.STATE_STOP_REQUESTED)

    def test_on_connection_ready_while_draining_does_not_consume(self) -> None:
        """A channel reopened while draining does not consume again."""
        p = self.mock_setup()
        p.consumer = mock.Mock()
        conn = mock.Mock(spec=connection_mod.Connection)
        conn.should_consume = True
        conn.channel = mock.Mock()
        p.connections = {'c': conn}
        p.state = p.STATE_STOP_REQUESTED
        p.on_connection_ready('c')
        conn.consume.assert_not_called()

    def test_complete_pending_tasks_runs_them(self) -> None:
        """#72 shutdown-scheduled tasks are run to completion."""
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        ran: list[bool] = []

        async def work() -> None:
            ran.append(True)

        self._obj.ioloop = loop
        task = loop.create_task(work())
        self._obj._complete_pending_tasks()
        self.assertTrue(task.done())
        self.assertEqual(ran, [True])

    def test_complete_pending_tasks_abandons_stuck_tasks(self) -> None:
        """A task that never finishes does not block the process exit."""
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        self._obj.ioloop = loop
        task = loop.create_task(asyncio.Event().wait())
        config = self._obj.config.model_copy(update={'shutdown_timeout': 0.01})
        with (
            mock.patch.object(
                type(self._obj), 'config', new_callable=mock.PropertyMock
            ) as cfg,
            self.assertLogs('rejected.process', 'WARNING'),
        ):
            cfg.return_value = config
            self._obj._complete_pending_tasks()
        self.assertFalse(task.done())

    def test_on_connection_failure_while_processing_reconnects(self) -> None:
        """#75 a terminal failure while processing triggers a reconnect."""
        p = self.mock_setup()
        conn = mock.Mock(spec=connection_mod.Connection)
        conn.name = 'c'
        p.connections['c'] = conn
        p.state = p.STATE_PROCESSING
        p.on_connection_failure('c')
        conn.connect.assert_called_once()

    def test_on_connection_failure_while_idle_shuts_down(self) -> None:
        """A failed connection while idle, with another connection still
        open, shuts the process down instead of leaving a zombie.

        """
        p = self.mock_setup()
        failed = mock.Mock(spec=connection_mod.Connection, is_closed=True)
        other = mock.Mock(spec=connection_mod.Connection, is_closed=False)
        p.connections = {'a': failed, 'b': other}
        p.state = p.STATE_IDLE
        with mock.patch.object(p, 'shutdown_connections') as sc:
            p.on_connection_failure('a')
        sc.assert_called_once()
        failed.connect.assert_not_called()

    def test_on_connection_closed_while_connecting_reconnects(self) -> None:
        """A connection closed during startup reconnects, so startup does
        not wait for it forever.

        """
        p = self.mock_setup()
        conn = mock.Mock(spec=connection_mod.Connection)
        p.connections = {'c': conn}
        p.state = p.STATE_CONNECTING
        p.on_connection_closed('c')
        conn.connect.assert_called_once()

    def test_on_connection_ready_reconnect_consumes(self) -> None:
        """#84 a reconnecting connection re-issues its own consume."""
        p = self.mock_setup()
        p.consumer = mock.Mock()
        conn = mock.Mock(spec=connection_mod.Connection)
        conn.name = 'c'
        conn.should_consume = True
        conn.channel = mock.Mock()
        p.connections['c'] = conn
        p.state = p.STATE_PROCESSING
        p.on_connection_ready('c')
        conn.consume.assert_called_once()

    def test_reject_no_ack_does_not_raise(self) -> None:
        """#85 reject() is a metrics-only no-op when ack is disabled."""
        raw = copy.deepcopy(_CONFIG_RAW)
        raw['Consumers']['MockConsumer']['ack'] = False
        args = {**self.mock_args, 'config': _make_config(raw)}
        p = self.mock_setup(self.new_process(args))
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        ctx = _make_ctx(conn=mock_conn)
        mocks.CHANNEL.basic_nack = mock.Mock()

        p.reject(ctx, requeue=True)

        mocks.CHANNEL.basic_nack.assert_not_called()
        self.assertTrue(ctx.measurement.tags.get(p.NACKED))

    def test_ack_returned_message_skips_broker(self) -> None:
        """#86 returned messages have no delivery tag to ack."""
        p = self.mock_setup()
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        ctx = _make_ctx(
            conn=mock_conn,
            message=_make_message(delivery_tag=None, returned=True),
        )
        mocks.CHANNEL.basic_ack = mock.Mock()

        p.ack_message(ctx)

        mocks.CHANNEL.basic_ack.assert_not_called()

    def test_reject_returned_message_skips_broker(self) -> None:
        """#86 returned messages are not nacked on the broker."""
        p = self.mock_setup()
        mock_conn = mock.Mock(spec=connection_mod.Connection)
        mock_conn.is_running = True
        ctx = _make_ctx(
            conn=mock_conn,
            message=_make_message(delivery_tag=None, returned=True),
        )
        mocks.CHANNEL.basic_nack = mock.Mock()

        p.reject(ctx, requeue=True)

        mocks.CHANNEL.basic_nack.assert_not_called()

    def test_shutdown_connections_sets_stop_deadline(self) -> None:
        """Shutdown does not wait forever for the broker to reply."""
        p = self.mock_setup()
        with mock.patch.object(p.ioloop, 'call_later') as call_later:
            p.shutdown_connections()
        call_later.assert_called_once_with(
            p.config.shutdown_timeout, p.on_ready_to_stop
        )

    def test_shutdown_connections_shuts_down_connecting(self) -> None:
        """#87 connections still connecting are also shut down."""
        p = self.mock_setup()
        conn = mock.Mock(spec=connection_mod.Connection)
        conn.is_running = False
        conn.is_connecting = True
        p.connections['c'] = conn
        p.shutdown_connections()
        conn.shutdown.assert_called_once()

    def test_on_sigabrt_schedules_stop(self) -> None:
        """#88 SIGABRT schedules stop() on the loop, no direct I/O."""
        p = self.mock_setup()
        p.ioloop = mock.Mock()
        p.on_sigabrt(signal.SIGABRT, None)
        p.ioloop.call_soon_threadsafe.assert_called_once_with(
            p.stop, signal.SIGABRT
        )

    def test_on_sigprof_schedules_report(self) -> None:
        """#88 SIGPROF schedules the stats report on the loop."""
        p = self.mock_setup()
        p.ioloop = mock.Mock()
        p.on_sigprof(signal.SIGPROF, None)
        p.ioloop.call_soon_threadsafe.assert_called_once_with(p._report_stats)


class PostHogTests(unittest.TestCase):
    def new_process(self, raw: dict[str, typing.Any]) -> process.Process:
        with mock.patch('multiprocessing.Process'):
            return process.Process(
                group=None,
                name='MockProcess',
                kwargs={
                    'config': _make_config(raw),
                    'consumer_name': 'MockConsumer',
                    'stats_queue': 'StatsQueue',
                    'logging_config': {},
                },
            )

    def test_setup_posthog_without_api_key(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        with (
            mock.patch.object(process, 'posthog') as posthog,
            mock.patch('rejected.log.PostHogHandler.install') as install,
        ):
            self.assertIsNone(obj.setup_posthog(obj.config))
        posthog.Posthog.assert_not_called()
        # Removes a PostHog handler inherited from the parent process
        install.assert_called_once_with(None)

    def test_setup_posthog_consumer_overrides_global(self) -> None:
        raw = copy.deepcopy(_CONFIG_RAW)
        raw['posthog_api_key'] = 'global'
        raw['posthog_host'] = 'https://global'
        raw['Consumers']['MockConsumer']['posthog_api_key'] = 'consumer'
        raw['posthog_properties'] = {
            'team': 'global',
            'service': 'svc',
            'consumer_version': 'ignored',
        }
        raw['Consumers']['MockConsumer']['posthog_properties'] = {
            'team': 'consumer',
            'consumer_name': 'ignored',
        }
        obj = self.new_process(raw)
        with (
            mock.patch.object(process, 'posthog') as posthog,
            mock.patch.dict('os.environ', {'ENVIRONMENT': 'test'}),
            mock.patch('rejected.log.PostHogHandler.install') as install,
        ):
            client = obj.setup_posthog(obj.config)
        self.assertIs(client, posthog.Posthog.return_value)
        install.assert_called_once_with(client)
        posthog.Posthog.assert_called_once_with(
            'consumer',
            host='https://global',
            super_properties={
                'team': 'consumer',
                'service': 'svc',
                'consumer_name': 'MockConsumer',
                'rejected_version': __version__,
                'environment': 'test',
            },
        )

    def test_error_reporting_send_exception(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        ctx = _make_ctx(message=_make_message())
        try:
            raise ValueError('boom')
        except ValueError:
            exc_info = sys.exc_info()
        obj.error_reporting_send_exception(exc_info, ctx)
        args, kwargs = obj.posthog_client.capture_exception.call_args
        self.assertEqual(args, (exc_info,))
        properties = kwargs['properties']
        self.assertEqual(properties['delivery_tag'], 1)
        self.assertIn('time_spent', properties)
        self.assertNotIn('body', properties)
        self.assertNotIn('headers', properties)

    def test_error_reporting_send_exception_ignores_handled(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        try:
            raise consumer.ProcessingException('handled')
        except consumer.ProcessingException:
            obj.error_reporting_send_exception(sys.exc_info())
        obj.posthog_client.capture_exception.assert_not_called()

    def test_error_reporting_send_message(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        ctx = _make_ctx(message=_make_message())
        obj.error_reporting_send_message(
            'Unexpected status',
            {
                'status_code': 400,
                'routing_key': 'custom',
                '$exception_list': [],
                '$exception_level': 'debug',
            },
            'warning',
            ctx,
        )
        obj.posthog_client.capture.assert_called_once()
        args, kwargs = obj.posthog_client.capture.call_args
        self.assertEqual(args, ('$exception',))
        properties = kwargs['properties']
        self.assertEqual(
            properties['$exception_list'],
            [
                {
                    'type': 'Message',
                    'value': 'Unexpected status',
                    'mechanism': {'handled': True, 'synthetic': True},
                }
            ],
        )
        self.assertEqual(properties['$exception_level'], 'warning')
        self.assertEqual(properties['status_code'], 400)
        self.assertEqual(properties['routing_key'], 'custom')
        self.assertEqual(properties['delivery_tag'], 1)
        self.assertIn('time_spent', properties)
        self.assertNotIn('body', properties)
        self.assertNotIn('headers', properties)

    def test_error_reporting_send_message_uses_current_context(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        token = log.processing_context.set(_make_ctx(message=_make_message()))
        self.addCleanup(log.processing_context.reset, token)
        obj.error_reporting_send_message('Unexpected status')
        properties = obj.posthog_client.capture.call_args.kwargs['properties']
        self.assertEqual(properties['delivery_tag'], 1)
        self.assertEqual(properties['$exception_level'], 'error')

    def test_error_reporting_send_message_without_context(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        obj.error_reporting_send_message('Unexpected status')
        properties = obj.posthog_client.capture.call_args.kwargs['properties']
        self.assertEqual(
            set(properties), {'$exception_list', '$exception_level'}
        )

    def test_error_reporting_send_message_without_client(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        self.assertIsNone(obj.posthog_client)
        obj.error_reporting_send_message('Unexpected status')

    def test_error_reporting_sends_to_both_with_context(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        obj.posthog_client = mock.Mock()
        obj.sentry_client = True
        ctx = _make_ctx(message=_make_message())
        ctx.error_context.update({'step': 'save', 'routing_key': 'lost'})
        try:
            raise ValueError('boom')
        except ValueError:
            exc_info = sys.exc_info()
        with mock.patch.object(process, 'sentry_sdk') as sdk:
            scope = sdk.new_scope.return_value.__enter__.return_value
            obj.error_reporting_send_exception(exc_info, ctx)
            obj.error_reporting_send_message('Odd', level='info', ctx=ctx)
        sdk.capture_exception.assert_called_once_with(exc_info, scope=scope)
        sdk.capture_message.assert_called_once_with(
            'Odd', level='info', scope=scope
        )
        scope.set_tag.assert_any_call('step', 'save')
        extras = {c.args[0] for c in scope.set_extra.call_args_list}
        self.assertIn('delivery_tag', extras)
        self.assertNotIn('headers', extras)
        for call in (
            obj.posthog_client.capture_exception.call_args,
            obj.posthog_client.capture.call_args,
        ):
            properties = call.kwargs['properties']
            self.assertEqual(properties['step'], 'save')
            self.assertNotEqual(properties['routing_key'], 'lost')

    def test_deprecated_consumer_method_warns_once(self) -> None:
        obj = self.new_process(_CONFIG_RAW)
        instance = consumer.Consumer(config_module.Settings({}), obj)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('default')
            for _ in range(3):
                instance.send_exception_to_sentry((None, None, None))
        self.assertEqual(len(caught), 1)
        self.assertIs(caught[0].category, FutureWarning)
        self.assertEqual(caught[0].filename, __file__)

    def test_setup_sentry_ignores_rejected_exceptions(self) -> None:
        raw = copy.deepcopy(_CONFIG_RAW)
        raw['sentry_dsn'] = 'https://key@sentry.example.com/1'
        obj = self.new_process(raw)
        with mock.patch.object(process.sentry_sdk, 'init') as init:
            self.assertTrue(obj.setup_sentry(obj.config, 'MockConsumer'))
        self.assertEqual(
            init.call_args.kwargs['ignore_errors'],
            [exceptions.RejectedException],
        )
