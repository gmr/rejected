"""Rejected Exceptions"""

import typing


class RejectedException(Exception):
    """Base exception for :py:class:`~rejected.consumer.Consumer` related
    exceptions.

    If provided, the metric will be used to automatically record exception
    metric counts using the path
    `[prefix].[consumer-name].exceptions.[exception-type].[metric]`.

    Positional and keyword arguments are used to format the value that is
    passed in when providing the string value of the exception.

    :param str value: An optional value used in string representation
    :param str metric: An optional value for auto-instrumentation

    .. versionadded:: 3.19.0

    """

    METRIC_NAME: typing.ClassVar[str] = 'rejected-exception'

    def __init__(self, *args: typing.Any, **kwargs: typing.Any) -> None:
        if args and 'value' not in kwargs:
            self.args = args[1:]
        else:
            self.args = args
        self.metric: str | None = kwargs.pop('metric', None)
        raw_value = kwargs.pop('value', args[0] if args else '')
        self.value: str = str(raw_value)
        self.kwargs = kwargs

    def __str__(self) -> str:
        if not self.value:
            return repr(self)
        try:
            return self.value.format(*self.args, **self.kwargs)
        except (IndexError, KeyError):
            return self.value

    def __repr__(self) -> str:
        if not self.value:
            return f'{self.__class__.__name__}()'
        return f'{self.__class__.__name__}({self!s})'


class ConsumerException(RejectedException):
    """May be called when processing a message to indicate a problem
    that the Consumer may be experiencing that should cause it to stop.

    :param str value: An optional value used in string representation
    :param str metric: An optional value for auto-instrumentation

    """


class MessageException(RejectedException):
    """Invoke when a message should be rejected and not re-queued, but
    not due to a processing error that should cause the consumer to
    stop.

    :param str value: An optional value used in string representation
    :param str metric: An optional value for auto-instrumentation

    """


class ProcessingException(RejectedException):
    """Invoke when a message should be rejected and not re-queued, but
    not due to a processing error that should cause the consumer to
    stop. This should be used for when you want to reject a message
    which will be republished to a retry queue, without anything being
    stated about the exception.

    :param str value: An optional value used in string representation
    :param str metric: An optional value for auto-instrumentation

    """


class InitializationError(Exception):
    """Raised by rejected when :meth:`~rejected.consumer.Consumer.initialize`
    fails. The original exception is the ``__cause__``.

    It does not extend :class:`RejectedException`, so Sentry and PostHog
    report it, even when ``initialize()`` raised a
    :class:`ConsumerException`.

    """
