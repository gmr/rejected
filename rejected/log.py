"""Logging Related Things"""

from __future__ import annotations

import contextvars
import logging
import math
import time
import typing

from . import exceptions, models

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
IGNORED_EXCEPTIONS = (exceptions.RejectedException,)

# The message that the current asyncio task processes. Set with
# correlation_id in _Consumer._pre_execute, so PostHogHandler can add the
# message properties to exceptions that consumer code logs.
processing_context: contextvars.ContextVar[models.ProcessingContext | None] = (
    contextvars.ContextVar('processing_context', default=None)
)


# Severity of an event in PostHog error tracking
PostHogLevel = typing.Literal[
    'fatal', 'error', 'warning', 'log', 'info', 'debug'
]


def posthog_properties(
    ctx: models.ProcessingContext | None,
) -> dict[str, typing.Any]:
    """Return the PostHog event properties for the message in ctx.

    The body and headers are not sent: they can hold PII.

    """
    if ctx is None:
        return {}
    properties = ctx.message.model_dump(exclude={'body', 'headers'})
    properties['time_spent'] = math.ceil(
        (time.monotonic() - ctx.received_at) * 1000
    )
    return properties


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
                **posthog_properties(processing_context.get()),
            },
        )

    @classmethod
    def install(cls, client: typing.Any) -> None:
        """Make a handler for client the only PostHog handler on the root
        logger. With no client, remove all PostHog handlers.

        This also removes a handler that a consumer process inherits from
        the parent process when it forks.

        """
        root = logging.getLogger()
        for handler in list(root.handlers):
            if isinstance(handler, cls):
                root.removeHandler(handler)
        if client:
            root.addHandler(cls(client))
