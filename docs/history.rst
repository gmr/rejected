Changelog
=========

Unreleased
----------
- Fix a race on shutdown that closed the AMQP channel while a message was still being processed. ``Process.stop`` cancelled the consumer before checking whether a message was in flight, and because ``shutdown_connections`` changes the state to shutting down, the in-flight check never matched. The channel was closed as soon as RabbitMQ acknowledged the cancel, so a consumer that published or acked after that point raised ``ChannelWrongStateError``. The process now enters the stop-requested state and leaves the connections open until processing completes.
- When a message that was delivered before the cancel took effect is requeued during shutdown, wait for the connections to close before stopping the IOLoop so that buffered ack/nack frames are written to the socket.
- Shut down connections that are reopening their channel when the process stops. They were skipped because they are not in a running state, so the process never saw every connection close and was killed by the master process after the shutdown timeout.
- Check the delivery channel rather than the connection state when acking or nacking a message, so that a pending message requeued during shutdown is nacked instead of logging a misleading disconnect warning and counting as closed on complete.
- Send ``Basic.Cancel`` as soon as a stop is requested while a message is being processed, without closing the channel, so that RabbitMQ stops delivering messages while the in-flight message finishes. The channel is closed once processing completes and RabbitMQ has confirmed the cancel with ``Basic.CancelOk``, since deliveries that were already dispatched still arrive until then and pika discards deliveries on a closing channel. In auto-ack mode, messages that were delivered before the cancel took effect are processed before shutting down instead of being rejected, which raised ``RuntimeError`` and lost messages RabbitMQ had already acknowledged. In ack mode they are requeued before the channel is closed.
- Do not stop the IOLoop while a message is still being processed when a connection closes or fails after a stop was requested. The process waited for the message to finish only while the connections stayed open; if one closed, every connection being closed stopped the consumer and the IOLoop at once while ``execute`` was still waiting. The stop now completes after processing, and after any pending auto-ack messages are processed, and the process stops itself if the connections are already closed by then.
- Send ``Basic.Cancel`` before closing the channel when a connection that is consuming is shut down. The state was changed to shutting down before the check for an active consumer, so the channel was always closed directly, and the ``basic_cancel`` arguments were passed positionally in the order pika 0.x used rather than by keyword.
- Require pika 1.5.0 or later. Earlier releases discard deliveries for a consumer tag once ``basic_cancel`` has been called, before they reach the process, so in auto-ack mode the messages that RabbitMQ dispatched before it processed the cancel were lost rather than processed before shutting down.
- Log and return from ``Process.reject`` in auto-ack mode instead of raising ``RuntimeError``. The exception escaped ``on_processed`` before the state was reset, so a dropped, requeued, or failed message left the process in the processing state with the message still active, and a later stop waited for it to finish until the master process killed the consumer.
- Do not claim a pending message while another message is being processed. The drain scheduled when a message finished could remove the next pending message after a newer delivery had already started, leaving it waiting on the consumer lock where a stop request could not see it. In auto-ack mode that message was dropped once the active message finished and the connections were closed.
- Run ``Process.stop`` on the IOLoop through the asyncio signal handler rather than directly in the ``SIGABRT`` handler. The handler could interrupt ``reset_state`` between its state check and setting the state back to idle, which overwrote the stop request and left the process idle until it was killed.
- Add the ``shutdown_timeout`` application setting to configure how long the master process waits for consumer processes to finish and exit before they are forcibly killed. The default of 5 seconds matches the previous fixed wait. Values that are not a positive number are logged and replaced with the default.

3.23.2
------
- Allow :meth:`rejected.consumer.Consumer.shutdown` to be asynchronous by decorating it with :func:`tornado.gen.coroutine`. When it returns a future, the process waits for it to complete before stopping the IOLoop so that consumers can flush or close asynchronous clients during shutdown.
- Ignore repeated ready-to-stop notifications while the consumer is already shutting down so that an asynchronous shutdown is not interrupted.

3.23.1
------
- Fix an error in ``log_exception`` and clean up flake8 warnings

3.23.0
------
- Update on channel and connection callback to accept any `*args, **kwargs` to accommodate Pika updates. Since arguments are not used, except logging only.
- Update unit tests that may be broken due to asyncio / tornado updates.
- Shutdown message connection it we detect it's not running to allow the MCP to attempt reconnect.
- Update `rejected.testing` to not capture unhandled exceptions

3.22.3
------
- Loosen pyyaml for v6+ and Python 3.12

3.22.2
------
- Update on closed callback to receive an exception for Pika 1.3

3.22.1
------
- Handle AMQPHeartbeatTimeout gracefully - `#45 <https://github.com/gmr/rejected/pull/45>`_ - `joshehlinger <https://github.com/joshehlinger>`_

3.22.0
------
- Bump pika version from 0.13.1 to 1.2.0
  - Update kwargs to basic_qos call since parameter names and order changed.
  - Update kwargs to basic_consume call since parameter names and order changed.
  - Update on_channel_closed callback to expect the closing_reason since the reply_code and reply_text were moved to attributes of the ChannelClosed exception.
  - Set the callback as a kwarg for channel.confirm_delivery since new parameter was introduced.
  - Renamed `self.handle` to `self.connection` in Connection class for reference to pika.tornado_connection.TornadoConnection.
  - Add handling for new :exc:`pika.exceptions.ConnectionWrongStateError` when closing channel or connection.
  - Add support for `ssl_options` config parameters and deprecate `ssl` since it is no longer supported.

3.21.1
------
- FIXED an issue with a uncaught exception raised when connecting or reconnecting and can't a socket can not be connected.

3.21.0
------
- FIXED multiple Python 3.9 issues
  - Require helper >= 2.5.0, <3
  - Fix helper.controller.Controller import path in rejected.controller
  - Change from using a namedtuple to using a slotted Class due to issues pickling rejected.process.Callbacks
  - Just use profile instead of switching between cProfile and profile
  - Have helper fix log configuration after multiprocess popens the child process

3.20.10
-------
- FIXED a bug in rejected.testing PublishedMessage body and properties being swapped for republished messages  `#41 <https://github.com/gmr/rejected/pull/41>`_ - `nvllsvm <https://github.com/nvllsvm>`_

3.20.9
------
- FIXED a bug in rejected.testing that was introduced in 3.20.8  `#37 <https://github.com/gmr/rejected/pull/37>`_ - `nvllsvm <https://github.com/nvllsvm>`_
- FIXED a compatibility issue with Python 3.9  `#38 <https://github.com/gmr/rejected/pull/38>`_ - `nvllsvm <https://github.com/nvllsvm>`_

3.20.8
------
- FIXED a bug in rejected.testing when using only positional arguments `#36 <https://github.com/gmr/rejected/pull/36>`_ - `nvllsvm <https://github.com/nvllsvm>`_
- FIXED a defect in string formatting when raising an exception due to a missing setting

3.20.7
------
- Loosen the pin on pyyaml due to security issue

3.20.6
------

- FIXED an issue when TCP statsd fails to connect not calling the tcp on close callback

3.20.5
------

- When TCP statsd is enabled and the statsd client can not connect, shutdown `rejected.process.Process`
- Only log TCP statsd send_metric failures when the client believes it is connected
   - If send_metric failure occurs and it believes it's connected, shutdown `rejected.process.Process`
- Log state on AMQP connection failure

3.20.4
------

- FIXED :meth:`~rejected.consumer.Consumer.initialize` getting called twice in `rejected.testing`

3.20.3
------

- Catch an operational exceptions when checking if a process is still alive

3.20.2
------

- Catch a few operational exceptions when starting a consumer process

3.20.1
------

- Don't expect asyncio's Futures to have `exc_info()`.

3.20.0
------

- flake8 cleanup
- Update pins and minor fixes allowing support for Tornado 6, pika 0.13

3.19.21
-------

- Better handle RabbitMQ connection failures, forced connection close, broker shutdowns, etc

3.19.20
-------

- Address odd :meth:`~rejected.process.Connection.on_channel_closed` behavior with
  spinning connection creation when :exc:`pika.exceptions.ConnectionClosed`
  while trying to create a new channel.

3.19.19
-------

- FIXED :exc:`rejected.consumer.RejectedException` to not blow up when an exception
  was created with no args or kwargs.

3.19.18
-------

- FIXED :exc:`rejected.consumer.RejectedException` log message formatting when
  using format strings in the passed in value.

3.19.17
-------

- Ensure exceptions are cast to strings when logging in :class:`rejected.consumer.Consumer`

3.19.16
-------

- FIXED :meth:`~rejected.process.Connection.on_open` when pika raises
  :exc:`pika.exceptions.ConnectionClosed` when trying to create a new channel.

3.19.15
-------

- FIXED :meth:`~rejected.process.Connection.on_channel_closed` when pika raises
  :exc:`pika.exceptions.ConnectionClosed` when trying to create a new channel.

3.19.14
-------

- Fix misnamed ACK_PROCESSING_EXCEPTIONS constant in processing logic
- Hard pin to pika 0.12.0 due to breaking changes in 0.13

3.19.13
-------

- FIXED :exc:`rejected.consumer.RejectedException` to pull the metric and value
  args from the kwargs instead of explicitly defining them. This allows for
  consumers prior to 3.19 to experience the same metric style behavior as
  before.
- ADDED ``ACK_PROCESSING_EXCEPTIONS`` class level attribute to :class:`rejected.consumer.Consumer`
  that allows a consumer to ack a :exc:`~rejected.consumer.ProcessingException`
  instead of rejecting it, constraining the use of dead-lettering in RbbitMQ
  to :exc:`~rejected.consumer.MessageException`s.

3.19.12
-------

- Loosen the pika pin to work with Python 3.7

3.19.11
-------

- FIXED consumer cancellation handling to shutdown the connection

3.19.10
-------

- Address shutdown and dead process bugs

3.19.9
------

- TCP statsd wants a linefeed

3.19.8
------

- FIXED statsd TCP configuration setting bug (str vs bool)
- Log setup exceptions


3.19.7
------

- ADDED ability to connect to statsd via TCP for submitting metrics

3.19.6
------

- ADDED ability to disable including the hostname when submitting stats to statsd

3.19.5
------

- Add SSL connection flag support to configuration `#20 <https://github.com/gmr/rejected/pull/20>`_ - `code-fabriek <https://github.com/code-fabriek>`_
- Fix documentation for :py:class:`rejected.data.Measurement`
- Alter logging levels for connection failures
- Add :py:attr:`rejected.testing.AsyncTestCase.measurement`

3.19.4
------

- Try to handle a MCP process cleanup race condition better (Sentry REJECTED-DA)

3.19.3
------

- Really fix a bug with the processing time and message age metrics

3.19.2
------

- Fix a bug with the processing time and message age metrics
- Catch a timeout when waiting on a zombie

3.19.1
------

- Fix a bug in the new durations code

3.19.0
------

- Sentry client changes:
  - Do not assign version, let the client figure that out
  - Do not specify the versions of loaded modules, let the client figure that out
- Add `rejected.data.Measurement.add_duration`, changing the behavior of
  recorded durations, creating a stack of timings instead of a single timing
  for the key. For InfluxDB submissions, if there is a only a single value,
  that metric will continue to submit as previous versions. If there are multiple,
  the average, min, max, median, and 95th percentile values will be submitted.
- Add `rejected.consumer.Consumer.stats_add_duration`
- Deprecate `rejected.consumer.Consumer.stats_add_timing`
- Deprecate `rejected.consumer.Consumer.stats_add_timing`
- Consumer tags are now in the format `[consumer-name]-[os PID]`
- Created a base exception class `rejected.consumer.RejectedException`
- `rejected.consumer.ConsumerException`, `rejected.consumer.MessageException`,
  and `rejected.consumer.ProcessingException` extend `rejected.consumer.RejectedException`
- If a `rejected.consumer.ConsumerException`, `rejected.consumer.MessageException`,
  or `rejected.consumer.ProcessingException` are passed a keyword of `metric`,
  the consumer will automatically instrument a counter (statsd) or tag (InfluxDB)
  using the `metric` value.
- `rejected.consumer.ConsumerException`, `rejected.consumer.MessageException`,
  and `rejected.consumer.ProcessingException` now support "new style" string formatting,
  automatically applying the args and keyword args that are passed into the creation
  of the exception.
- Logging levels for exceptions changed:
  - `rejected.consumer.ConsumerException` are logged with error
  - `rejected.consumer.MessageException` are logged with info
  - `rejected.consumer.ProcessingException` are logged with warning
- Fix the handling of child startup failures in the MCP
- Fix a bug where un-configured consumers caused an exception in the MCP
- Handle the edge case when a connection specified in the consumer config does not exist
- Refactor how the version of the consumer module or package is determined
- Add `ProcessingException` as a top-level package export
- Fix misc docstrings
- Fix the use of `SIGABRT` being used from child processes to notify the MCP when
  processes exit, instead register for `SIGCHLD` in the MCP.

3.18.9
------

- Added :meth:`rejected.testing.AsyncTestCase.published_messages` and :class:`rejected.testing.PublishedMessage`
- Updated testing documentation
- Updated the setup.py extras install for testing to install all testing dependencies
- Made `raven` optional in `rejected.testing`

3.18.8
------

- Fix the mocks in `rejected.testing`

3.18.7
------

- Fix child process errors in shutdown
- Fix unfiltered connection list returned to a process, introduced in 3.18.4

3.18.6
------

- Move message age stat to Consumer, add method to override key

3.18.5
------

- Treat NotImplementedError as an unhandled exception

3.18.4
------

- Handle UNHANDLED_EXCEPTION in rejected.testing
- Add the `rejected.consumer.Consumer.io_loop` property
- Add the `testing` setup.py `extras_require` entry

3.18.3
------

- Fix ``rejected.consumer.Consumer.require_setting``

3.18.2
------

- Fix the republishing of dropped messages

3.18.1
------

- Fix ``ProcessingException`` AMQP header property assignment

3.18.0
------

- Add connection as an attribute of channel in ``rejected.testing``
- Refactor how error text is extracted in ``rejected.consumer.Consumer.execute``
- When a message raises a ProcessingException, the string value of the exception is added to the AMQP message headers property
- Messages dropped by a consumer can now be republished to a different exchange

3.17.4
------

- Don't start consuming until all connections are ready, fix shutdown

3.17.3
------

- Fix publisher confirmations

3.17.2
------

- Don't blow up if `stats` is not defined in config

3.17.1
------

- Documentation updates
- Fix the test for Consumer configuration

3.17.0
------

- `rejected.testing` updates
- Add automatic assignment of `correlation-id` to `rejected.consumer.Consumer`
- Only use `sentry_client` if it’s configured
- Behavior change: Don't spawn a process per connection, Spawn `qty` consumers with N connections
- Add State.is_active
- Add attributes for the connection the message was received on and if the message was published by the consumer and returned by RabbitMQ
- Deprecate `PublishingConsumer` and `SmartPublishingConsumer`, folding them into `Consumer` and `SmartConsumer` respectively
- Refactor to not have a singular channel instance, but rather a dict of channels for all connections
- Add the ability to specify a channel to publish a message on, defaulting to the channel the message was delivered on
- Add a property that indicates the current message that is being processed was returned by RabbitMQ
- Change `Consumer._execute` and `Consumer._set_channel` to be “public” but will hide from docs.
- Major Process refactor
    - Create a new Connection class to isolate direct AMQP connection/channel management from the Process class.
    - Alter Process to allow for multiple connections. This allows a consumer to consume from multiple AMQP broker connections or have AMQP broker connections that are not used for consuming. This could be useful for consuming from one broker and publishing to another broker in a different data center.
    - Add new ``enabled`` flag in the config for statsd and influxdb stats monitoring
    - Add a new behavior that puts pending messages sent into a ``collections.deque`` when a consumer is processing instead of just blocking on message delivery until processing is done. This could have a negative impact on memory utilization for consumers with large messages, but can be controlled by the ``qos_prefetch`` setting.
    - Process now sends messages returned from RabbitMQ to the Consumer
    - Process now will notify a consumer when RabbitMQ blocks and unblocks a connection

3.16.7
------

- Allow for any AMQP properties when testing

3.16.6
------

- Refactor and cleanup Sentry configuration and behavior

3.16.5
------

- Fix InfluxDB error metrics

3.16.4
------

- Update logging levels in `rejected.consumer.Consumer._execute`
- Set exception error strings in per-request measurements

3.16.3
------

- Better exception logging/sentry use in async consumers

3.16.2
------

- Fix a bug using -o in Python 3

3.16.1
------

- Add `rejected.consumer.Consumer.send_exception_to_sentry`

3.16.0
------

- Add `rejected.testing` testing framework

3.15.1
------

- Ensure that message age is always a float

3.15.0
------

- Sentry Updates
    - Catch all top-level startup exceptions and send them to sentry
    - Fix the sending of consumer exceptions to sentry

3.14.0
------

- Cleanup the shutdown and provide way to bypass cache in active_processes
- If a consumer has not responded back with stats info after 3 attempts, it will be shutdown and a new consumer will take its place.
- Add the consumer name to the extra values for logging

3.13.4
------

- Properly handle finishing in `rejected.consumer.Consumer.prepare`
- Fix default/class level config of error exchange, etc

3.13.3
------

- Fix `rejected.consumer.Consumer.stats_track_duration`

3.13.2
------

- Better backwards compatibility with `rejected.consumer.Consumer` "stats" commands

3.13.1
------

- Bugfixes:
    - Construct the proper InfluxDB base URL
    - Fix the mixin __init__ signature to support the new kwargs
    - Remove overly verbose logging

3.13.0
------

- Remove Python 2.6 support
- Documentation Updates
- consumer.Consumer: Accept multiple MESSAGE_TYPEs.
- PublishingConsumer: Remove routing key from metric.
- Add per-consumer sentry configuration
- Refactor Consumer stats and statsd support
- Update to use the per-message measurement
    - Changes how we submit measurements to statsd
      - Drops some redundant measurements that were submitted
      - Renames the exception measurement names
    - Adds support for InfluxDB
