"""Logging Related Things"""

from __future__ import annotations

import contextvars
import logging
import typing

from . import exceptions

# Per-task correlation id. Set for each message in _Consumer._pre_execute;
# because each message is processed in its own asyncio task, the value is
# isolated per task and does not clobber concurrent messages.
correlation_id: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    'correlation_id', default=None
)


class CorrelationFilter(logging.Formatter):
    """Filter records that have a correlation_id"""

    def __init__(self, exists: bool | None = None) -> None:
        super().__init__()
        self.exists = exists

    def filter(self, record: logging.LogRecord) -> bool:
        if self.exists:
            return hasattr(record, 'correlation_id')
        return not hasattr(record, 'correlation_id')


class CorrelationAdapter(logging.LoggerAdapter[logging.Logger]):
    """A LoggerAdapter that appends a correlation ID to the message
    record properties.

    """

    def __init__(
        self, logger: logging.Logger, consumer: typing.Any, **extra: typing.Any
    ) -> None:
        self.logger = logger
        self.consumer = consumer
        super().__init__(logger, extra)

    def process(
        self, msg: str, kwargs: typing.MutableMapping[str, typing.Any]
    ) -> tuple[str, typing.MutableMapping[str, typing.Any]]:
        kwargs['extra'] = {
            'correlation_id': correlation_id.get()
            or self.consumer.correlation_id,
            'consumer': self.consumer.name,
        }
        return msg, kwargs


# Exceptions that are part of normal message handling, not errors to report
IGNORED_EXCEPTIONS = (
    exceptions.ConsumerException,
    exceptions.MessageException,
    exceptions.ProcessingException,
)


class PostHogHandler(logging.Handler):
    """Send exceptions logged at ERROR or above to PostHog.

    The PostHog client skips an exception that it already captured, so an
    exception that rejected reports directly is not sent again.

    """

    def __init__(self, client: typing.Any) -> None:
        super().__init__(logging.ERROR)
        self.client = client

    def emit(self, record: logging.LogRecord) -> None:
        if (
            not record.exc_info
            or record.exc_info[1] is None
            or isinstance(record.exc_info[1], IGNORED_EXCEPTIONS)
            # Do not report errors from the PostHog client itself
            or record.name.startswith('posthog')
        ):
            return
        self.client.capture_exception(
            record.exc_info,
            properties={
                'logger': record.name,
                'log_message': record.getMessage(),
            },
        )

    @classmethod
    def install(cls, client: typing.Any) -> None:
        """Add a handler for the client to the root logger, if not there."""
        root = logging.getLogger()
        if not any(
            isinstance(h, cls) and h.client is client for h in root.handlers
        ):
            root.addHandler(cls(client))
