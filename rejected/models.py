"""Pydantic models for rejected configuration, messages, and data."""

import datetime
import decimal
import enum
import os
import time
import typing

import pydantic

from . import measurement as measurement_mod

# Configuration models

# PostHog property names that rejected sets. Custom properties with these
# names are removed, so the configuration cannot change the source of an
# event.
_POSTHOG_RESERVED = frozenset(
    {'consumer_name', 'consumer_version', 'environment', 'rejected_version'}
)


def _drop_reserved(value: dict[str, typing.Any]) -> dict[str, typing.Any]:
    return {k: v for k, v in value.items() if k not in _POSTHOG_RESERVED}


PostHogProperties = typing.Annotated[
    dict[str, typing.Any], pydantic.AfterValidator(_drop_reserved)
]


def _statsd_port() -> int:
    """Return the STATSD_PORT env value, falling back to 8125 when it is
    unset or not a valid integer so a bad env var can't abort startup."""
    try:
        return int(os.environ.get('STATSD_PORT', '8125'))
    except ValueError:
        return 8125


class ConnectionRef(pydantic.BaseModel):
    """A named connection reference used in a consumer's connections list."""

    name: str
    consume: bool = True
    confirm: bool = False


class ConnectionConfig(pydantic.BaseModel):
    """A single RabbitMQ connection configuration."""

    model_config = pydantic.ConfigDict(populate_by_name=True)

    host: str = 'localhost'
    port: int = 5672
    user: str = 'guest'
    password: str = pydantic.Field('guest', alias='pass')
    ssl: bool = False
    vhost: str = '/'
    heartbeat_interval: int = 300
    frame_max: int = 131072
    socket_timeout: int = 10
    ssl_options: dict[str, typing.Any] = pydantic.Field(default_factory=dict)


class StatsdConfig(pydantic.BaseModel):
    """Statsd configuration. When a value is not set explicitly, ``host``,
    ``port``, and ``prefix`` fall back to the ``STATSD_HOST``,
    ``STATSD_PORT``, and ``STATSD_PREFIX`` environment variables before
    the hardcoded defaults.

    """

    enabled: bool = False
    host: str = pydantic.Field(
        default_factory=lambda: os.environ.get('STATSD_HOST', 'localhost')
    )
    port: int = pydantic.Field(default_factory=_statsd_port)
    prefix: str = pydantic.Field(
        default_factory=lambda: os.environ.get('STATSD_PREFIX', 'rejected')
    )
    tcp: bool = False
    include_hostname: bool = True


class PrometheusConfig(pydantic.BaseModel):
    enabled: bool = False
    address: str = '127.0.0.1'
    port: int = 9090


class StatsConfig(pydantic.BaseModel):
    log: bool = False
    prometheus: PrometheusConfig = pydantic.Field(
        default_factory=PrometheusConfig
    )
    statsd: StatsdConfig = pydantic.Field(default_factory=StatsdConfig)


class SchemaRegistryConfig(pydantic.BaseModel):
    """Schema registry configuration."""

    type: typing.Literal['file', 'http'] = 'file'
    uri: str = ''  # URI with {0} placeholder for message type


class ConsumerConfig(pydantic.BaseModel):
    consumer: str | None = None
    connections: list[str | ConnectionRef] = pydantic.Field(
        default_factory=list
    )
    qty: int = 1
    queue: str | None = None
    ack: bool = True
    qos_prefetch: int = 1
    max_errors: int = 5
    error_exchange: str | None = None
    sentry_dsn: str | None = None
    posthog_api_key: str | None = None
    posthog_host: str | None = None
    posthog_properties: PostHogProperties = pydantic.Field(
        default_factory=dict
    )
    drop_exchange: str | None = None
    drop_invalid_messages: bool | None = None
    message_type: str | None = None
    error_max_retry: int | None = None
    config: dict[str, typing.Any] = pydantic.Field(default_factory=dict)


class Config(pydantic.BaseModel):
    """Application configuration."""

    model_config = pydantic.ConfigDict(populate_by_name=True)

    poll_interval: float = 60.0
    shutdown_timeout: float = pydantic.Field(
        default=5.0, gt=0, allow_inf_nan=False
    )
    schema_registry: SchemaRegistryConfig | None = None
    sentry_dsn: str | None = None
    posthog_api_key: str | None = None
    posthog_host: str | None = None
    posthog_properties: PostHogProperties = pydantic.Field(
        default_factory=dict
    )
    stats: StatsConfig = pydantic.Field(default_factory=StatsConfig)
    connections: dict[str, ConnectionConfig] = pydantic.Field(
        default_factory=dict, alias='Connections'
    )
    consumers: dict[str, ConsumerConfig] = pydantic.Field(
        default_factory=dict, alias='Consumers'
    )
    logging: dict[str, typing.Any] = pydantic.Field(default_factory=dict)


# Processing Model
class Callbacks(pydantic.BaseModel):
    """Callbacks to the processor from the connection"""

    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)

    on_ready: typing.Callable[..., typing.Any]
    on_connection_failure: typing.Callable[..., typing.Any]
    on_closed: typing.Callable[..., typing.Any]
    on_blocked: typing.Callable[..., typing.Any]
    on_unblocked: typing.Callable[..., typing.Any]
    on_confirmation: typing.Callable[..., typing.Any]
    on_delivery: typing.Callable[..., typing.Any]
    on_return: typing.Callable[..., typing.Any]


# AMQ Field Table definition

type FieldValue = (
    bool
    | int
    | float
    | decimal.Decimal
    | str
    | bytes
    | datetime.datetime
    | list[FieldValue]
    | FieldTable
    | None
)
type FieldTable = dict[str, FieldValue]


# Message model


class Message(pydantic.BaseModel):
    """The deserialized message to be processed by the consumer."""

    delivery_tag: int | None
    exchange: str | None
    routing_key: str | None
    returned: bool = False

    body: typing.Any

    app_id: str | None
    content_encoding: str | None
    content_type: str | None
    correlation_id: str | None
    delivery_mode: int | None
    expiration: str | None
    headers: FieldTable | None
    message_id: str | None
    type: str | None
    priority: int | None
    redelivered: bool
    reply_to: str | None
    timestamp: datetime.datetime | None
    user_id: str | None


# Result codes


class Result(enum.IntEnum):
    """Result codes returned by Consumer.execute() to indicate how the
    message should be handled by the process."""

    MESSAGE_ACK = 1
    MESSAGE_DROP = 2
    MESSAGE_REQUEUE = 3
    CONSUMER_EXCEPTION = 10
    MESSAGE_EXCEPTION = 11
    PROCESSING_EXCEPTION = 12
    UNHANDLED_EXCEPTION = 13


class ProcessingContext(pydantic.BaseModel):
    """Tracks a single in-flight message being processed."""

    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)

    connection: typing.Any  # connection.Connection (avoid circular import)
    channel: typing.Any  # pika.channel.Channel
    raw_body: bytes = b''  # original bytes before decoding
    received_at: float = pydantic.Field(default_factory=time.monotonic)
    message: Message
    measurement: measurement_mod.Measurement = pydantic.Field(
        default_factory=measurement_mod.Measurement
    )
    result: Result | None = None
    message_age_key: str | None = None
    error_context: dict[str, str] = pydantic.Field(default_factory=dict)
