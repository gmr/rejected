"""Tests for rejected.consumer"""

import asyncio
import datetime
import typing
import unittest
from unittest import mock

from rejected import config as config_module
from rejected import connection as connection_mod
from rejected import consumer, exceptions, log, models


def _make_message(**kwargs: typing.Any) -> models.Message:
    defaults: dict[str, typing.Any] = {
        'delivery_tag': 1,
        'exchange': 'exchange',
        'routing_key': 'routing_key',
        'body': '{"foo": "bar"}',
        'app_id': 'bar',
        'content_encoding': None,
        'content_type': 'application/json',
        'correlation_id': 'c123',
        'delivery_mode': 2,
        'expiration': '32768',
        'headers': {'foo': 'bar'},
        'message_id': 'mid123',
        'type': 'test',
        'priority': 5,
        'redelivered': False,
        'reply_to': 'rtrk',
        'returned': False,
        'timestamp': datetime.datetime.now(tz=datetime.UTC),
        'user_id': 'foo',
    }
    defaults.update(kwargs)
    return models.Message(**defaults)


def _make_ctx(
    message: models.Message | None = None,
) -> models.ProcessingContext:
    mock_conn = mock.Mock(spec=connection_mod.Connection)
    mock_conn.is_running = True
    return models.ProcessingContext(
        connection=mock_conn,
        channel=mock.Mock(),
        message=message or _make_message(),
    )


class ConsumerInitializationTests(unittest.TestCase):
    def test_configuration_is_assigned(self):
        cfg = config_module.Settings({'foo': 'bar'})
        obj = consumer.Consumer(cfg, None)
        self.assertEqual(obj._settings, cfg)

    def test_context_is_none(self):
        obj = consumer.Consumer(config_module.Settings({}), None)
        self.assertIsNone(obj._context)


class ConsumerDefaultProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_process_raises_exception(self):
        obj = consumer.Consumer(config_module.Settings({}), None)
        with self.assertRaises(NotImplementedError):
            await obj.process()


class ConsumerSetChannelTests(unittest.TestCase):
    def test_set_channel_assigns_to_channel(self):
        obj = consumer.Consumer(config_module.Settings({}), None)
        ch = mock.Mock()
        obj.set_channel('mock', ch)
        self.assertEqual(obj._channels['mock'], ch)


class TestConsumer(consumer.Consumer):
    async def process(self):
        pass


class ConsumerExecuteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.obj = TestConsumer(config_module.Settings({}), None)

    async def test_execute_calls_process(self):
        ctx = _make_ctx()
        with mock.patch.object(
            self.obj, 'process', new_callable=mock.AsyncMock
        ) as process_mock:
            await self.obj.execute(ctx)
            process_mock.assert_called_once()
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)

    async def test_execute_sets_context(self):
        """During processing, self._context is set."""
        captured = {}

        async def capture_process():
            captured['ctx'] = self.obj._context

        self.obj.process = capture_process
        ctx = _make_ctx()
        await self.obj.execute(ctx)
        self.assertIs(captured['ctx'], ctx)

    async def test_execute_clears_context_after(self):
        ctx = _make_ctx()
        await self.obj.execute(ctx)
        self.assertIsNone(self.obj._context)

    async def test_execute_drops_invalid_message_type(self):
        class TypedConsumer(consumer.Consumer):
            MESSAGE_TYPE = 'expected'
            DROP_INVALID_MESSAGES = True

            async def process(self):
                pass

        obj = TypedConsumer(config_module.Settings({}), None)
        ctx = _make_ctx(_make_message(type='wrong'))
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_DROP)

    async def test_execute_rejects_invalid_message_type(self):
        class TypedConsumer(consumer.Consumer):
            MESSAGE_TYPE = 'expected'

            async def process(self):
                pass

        obj = TypedConsumer(config_module.Settings({}), None)
        ctx = _make_ctx(_make_message(type='wrong'))
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_EXCEPTION)

    async def test_execute_sets_result_on_ctx(self):
        ctx = _make_ctx()
        await self.obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)

    async def test_consumer_exception_result(self):
        async def raise_consumer_exc():
            raise exceptions.ConsumerException('boom')

        self.obj.process = raise_consumer_exc
        ctx = _make_ctx()
        await self.obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.CONSUMER_EXCEPTION)

    async def test_unhandled_exception_result(self):
        async def raise_value_error():
            raise ValueError('boom')

        self.obj.process = raise_value_error
        ctx = _make_ctx()
        await self.obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.UNHANDLED_EXCEPTION)


class ConsumerPropertyTests(unittest.IsolatedAsyncioTestCase):
    """Test that properties are accessible DURING processing."""

    async def test_properties_during_processing(self):
        """All message properties are accessible via self.* during
        process()."""
        msg = _make_message()
        captured: dict[str, typing.Any] = {}

        class PropConsumer(consumer.Consumer):
            async def process(self):
                captured['body'] = self.body
                captured['app_id'] = self.app_id
                captured['content_encoding'] = self.content_encoding
                captured['content_type'] = self.content_type
                captured['correlation_id'] = self.correlation_id
                captured['exchange'] = self.exchange
                captured['expiration'] = self.expiration
                captured['headers'] = self.headers
                captured['message_id'] = self.message_id
                captured['message_type'] = self.message_type
                captured['name'] = self.name
                captured['priority'] = self.priority
                captured['redelivered'] = self.redelivered
                captured['reply_to'] = self.reply_to
                captured['returned'] = self.returned
                captured['routing_key'] = self.routing_key
                captured['timestamp'] = self.timestamp
                captured['user_id'] = self.user_id

        obj = PropConsumer(config_module.Settings({'foo': 'bar'}), None)
        ctx = _make_ctx(msg)
        await obj.execute(ctx)

        self.assertEqual(captured['body'], msg.body)
        self.assertEqual(captured['app_id'], msg.app_id)
        self.assertEqual(captured['content_encoding'], msg.content_encoding)
        self.assertEqual(captured['content_type'], msg.content_type)
        self.assertEqual(captured['correlation_id'], msg.correlation_id)
        self.assertEqual(captured['exchange'], msg.exchange)
        self.assertEqual(captured['expiration'], msg.expiration)
        self.assertEqual(captured['headers'], msg.headers)
        self.assertEqual(captured['message_id'], msg.message_id)
        self.assertEqual(captured['message_type'], msg.type)
        self.assertEqual(captured['name'], 'PropConsumer')
        self.assertEqual(captured['priority'], msg.priority)
        self.assertEqual(captured['redelivered'], msg.redelivered)
        self.assertEqual(captured['reply_to'], msg.reply_to)
        self.assertEqual(captured['returned'], msg.returned)
        self.assertEqual(captured['routing_key'], msg.routing_key)
        self.assertEqual(captured['timestamp'], msg.timestamp)
        self.assertEqual(captured['user_id'], msg.user_id)

    async def test_properties_none_after_execute(self):
        """Properties return None after execute completes."""
        obj = TestConsumer(config_module.Settings({}), None)
        ctx = _make_ctx()
        await obj.execute(ctx)
        self.assertIsNone(obj.app_id)
        self.assertIsNone(obj.body)

    async def test_settings_accessible(self):
        obj = TestConsumer(config_module.Settings({'foo': 'bar'}), None)
        self.assertEqual(obj.settings.get('foo'), 'bar')


class _TypedAgeKeyConsumer(consumer.Consumer):
    async def process(self) -> None:
        pass

    def message_age_key(self) -> str:
        return f'{self.message_type}.message_age'


class MessageAgeKeyTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_key(self) -> None:
        ctx = _make_ctx()
        await TestConsumer(config_module.Settings({}), None).execute(ctx)
        self.assertEqual(ctx.message_age_key, 'message_age')

    async def test_override_reads_message_properties(self) -> None:
        obj = _TypedAgeKeyConsumer(config_module.Settings({}), None)
        ctx = _make_ctx(_make_message(type='priority-1'))
        await obj.execute(ctx)
        self.assertEqual(ctx.message_age_key, 'priority-1.message_age')
        self.assertIsNone(obj._context)

    async def test_dropped_message_gets_key(self) -> None:
        class Typed(_TypedAgeKeyConsumer):
            MESSAGE_TYPE = 'expected'
            DROP_INVALID_MESSAGES = True

        obj = Typed(config_module.Settings({}), None)
        ctx = _make_ctx(_make_message(type='priority-1'))
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_DROP)
        self.assertEqual(ctx.message_age_key, 'priority-1.message_age')
        self.assertIsNone(obj._context)

    async def test_no_timestamp_skips_key(self) -> None:
        class C(TestConsumer):
            def message_age_key(self) -> str:
                if self.timestamp is None:
                    raise ValueError('no timestamp')
                return f'{self.timestamp:%Y}.message_age'

        ctx = _make_ctx(_make_message(timestamp=None))
        await C(config_module.Settings({}), None).execute(ctx)
        self.assertIsNone(ctx.message_age_key)
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)

    async def test_failing_override_falls_back(self) -> None:
        class C(TestConsumer):
            def message_age_key(self) -> str:
                raise RuntimeError('boom')

        ctx = _make_ctx()
        await C(config_module.Settings({}), None).execute(ctx)
        self.assertEqual(ctx.message_age_key, 'message_age')
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)

    async def test_override_sees_current_correlation_id(self) -> None:
        class C(TestConsumer):
            def message_age_key(self) -> str:
                return f'{self.correlation_id}.message_age'

        ctx = _make_ctx(_make_message(correlation_id='abc'))
        await C(config_module.Settings({}), None).execute(ctx)
        self.assertEqual(ctx.message_age_key, 'abc.message_age')

    async def test_dropped_message_body_not_reused(self) -> None:
        class Typed(TestConsumer):
            MESSAGE_TYPE = 'expected'
            DROP_INVALID_MESSAGES = True

            def message_age_key(self) -> str:
                return f'{self.body}.message_age'

        obj = Typed(config_module.Settings({}), None)
        first = _make_ctx(_make_message(type='wrong', body='a'))
        second = _make_ctx(_make_message(type='wrong', body='b'))
        await obj.execute(first)
        await obj.execute(second)
        self.assertEqual(first.message_age_key, 'a.message_age')
        self.assertEqual(second.message_age_key, 'b.message_age')

    async def test_functional_consumer_default_key(self) -> None:
        class C(consumer.FunctionalConsumer):
            async def process(self, ctx: models.ProcessingContext) -> None:
                pass

        ctx = _make_ctx()
        await C(config_module.Settings({}), None).execute(ctx)
        self.assertEqual(ctx.message_age_key, 'message_age')


class ConsumerLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_finish_is_called(self):
        """#68 finish() runs after process() in the standard lifecycle."""
        calls: list[str] = []

        class LC(consumer.Consumer):
            async def prepare(self):
                calls.append('prepare')

            async def process(self):
                calls.append('process')

            async def finish(self):
                calls.append('finish')

        obj = LC(config_module.Settings({}), None)
        await obj.execute(_make_ctx())
        self.assertEqual(calls, ['prepare', 'process', 'finish'])


class RepublishPropertyTests(unittest.IsolatedAsyncioTestCase):
    async def test_processing_error_preserves_properties(self):
        """#69 republished messages keep the original AMQP properties."""

        class PC(consumer.Consumer):
            async def process(self):
                raise exceptions.ProcessingException('boom')

        proc = mock.Mock()
        proc.queue_name = 'q'
        proc.sentry_client = None
        obj = PC(config_module.Settings({}), proc)
        msg = _make_message()
        ctx = _make_ctx(msg)
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.PROCESSING_EXCEPTION)
        props = ctx.channel.basic_publish.call_args.kwargs['properties']
        self.assertEqual(props.content_type, msg.content_type)
        self.assertEqual(props.correlation_id, msg.correlation_id)
        self.assertEqual(props.type, msg.type)
        self.assertEqual(props.priority, msg.priority)
        self.assertEqual(props.expiration, msg.expiration)


class ErrorReportingTests(unittest.IsolatedAsyncioTestCase):
    async def test_send_message(self):
        class MC(consumer.Consumer):
            async def process(self):
                self.error_reporting_send_message(
                    'Unexpected status', {'status_code': 400}, 'warning'
                )

        proc = mock.Mock()
        obj = MC(config_module.Settings({}), proc)
        ctx = _make_ctx()
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)
        proc.error_reporting_send_message.assert_called_once_with(
            'Unexpected status', {'status_code': 400}, 'warning'
        )

    async def test_context_is_per_message(self):
        class C(consumer.FunctionalConsumer):
            async def process(self, ctx):
                self.error_reporting_set_context('dropped', 'x')
                self.error_reporting_unset_context('dropped')

                async def child():
                    self.error_reporting_set_context(
                        'id', ctx.message.correlation_id
                    )

                await asyncio.gather(child())

        obj = C(config_module.Settings({}), None)
        first = _make_ctx(_make_message(correlation_id='a'))
        second = _make_ctx(_make_message(correlation_id='b'))
        await asyncio.gather(obj.execute(first), obj.execute(second))
        self.assertEqual(first.error_context, {'id': 'a'})
        self.assertEqual(second.error_context, {'id': 'b'})

    async def test_context_is_restored_after_execute(self):
        class F(consumer.FunctionalConsumer):
            async def process(self, ctx):
                pass

        for cls in (TestConsumer, F):
            with self.subTest(cls.__name__):
                obj = cls(config_module.Settings({}), None)
                ctx = _make_ctx()
                await obj.execute(ctx)
                obj.error_reporting_set_context('late', 'value')
                self.assertEqual(ctx.error_context, {})

    async def test_context_outside_a_message_is_ignored(self):
        obj = consumer.Consumer(config_module.Settings({}), None)
        obj.error_reporting_set_context('key', 'value')
        obj.error_reporting_unset_context('key')

    async def test_deprecated_methods_warn(self):
        obj = consumer.Consumer(config_module.Settings({}), mock.Mock())
        for name, args in (
            ('send_exception_to_sentry', (None,)),
            ('send_exception_to_posthog', (None,)),
            ('set_sentry_context', ('tag', 'value')),
            ('unset_sentry_context', ('tag',)),
        ):
            with self.subTest(name), self.assertWarns(FutureWarning):
                getattr(obj, name)(*args)


class ProcessingExceptionsHeaderTests(unittest.IsolatedAsyncioTestCase):
    async def test_non_numeric_header_does_not_raise(self):
        """#80 a non-numeric X-Processing-Exceptions header is tolerated."""

        class MR(consumer.Consumer):
            ERROR_MAX_RETRY = 3

            async def process(self):
                pass

        obj = MR(config_module.Settings({}), None)
        msg = _make_message(headers={'X-Processing-Exceptions': 'not-a-num'})
        ctx = _make_ctx(msg)
        await obj.execute(ctx)
        self.assertEqual(ctx.result, models.Result.MESSAGE_ACK)


class KeyboardInterruptTests(unittest.IsolatedAsyncioTestCase):
    async def test_keyboard_interrupt_does_not_reject(self):
        """#82 the KeyboardInterrupt handler no longer double-nacks."""

        class KC(consumer.Consumer):
            async def process(self):
                raise KeyboardInterrupt()

        proc = mock.Mock()
        proc.sentry_client = None
        obj = KC(config_module.Settings({}), proc)
        ctx = _make_ctx()
        await obj.execute(ctx)
        proc.reject.assert_not_called()
        proc.stop.assert_called_once()
        self.assertEqual(ctx.result, models.Result.MESSAGE_REQUEUE)


class CorrelationTests(unittest.IsolatedAsyncioTestCase):
    async def test_correlation_id_set_on_message(self):
        """#81 a missing correlation id is generated and carried on ctx."""

        class C(consumer.Consumer):
            async def process(self):
                pass

        obj = C(config_module.Settings({}), None)
        msg = _make_message(correlation_id=None, message_id=None)
        ctx = _make_ctx(msg)
        await obj.execute(ctx)
        self.assertIsNotNone(ctx.message.correlation_id)

    async def test_correlation_isolated_per_message(self):
        """#81 concurrent messages do not clobber each other's id."""
        seen: dict[str, str | None] = {}
        prop: dict[str, str | None] = {}

        class C(consumer.FunctionalConsumer):
            async def process(self, ctx):
                await asyncio.sleep(0.01)
                seen[ctx.message.correlation_id] = log.correlation_id.get()
                prop[ctx.message.correlation_id] = self.correlation_id

        obj = C(config_module.Settings({}), None)
        ctx1 = _make_ctx(_make_message(correlation_id='a'))
        ctx2 = _make_ctx(_make_message(correlation_id='b'))
        await asyncio.gather(obj.execute(ctx1), obj.execute(ctx2))
        self.assertEqual(seen['a'], 'a')
        self.assertEqual(seen['b'], 'b')
        # The public property must also be task-local, not clobbered by
        # the other in-flight message via shared instance state.
        self.assertEqual(prop['a'], 'a')
        self.assertEqual(prop['b'], 'b')
