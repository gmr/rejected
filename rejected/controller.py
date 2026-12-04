"""
OS Level controlling class: CLI entry point, signal handling, MCP lifecycle.
"""

from __future__ import annotations

import argparse
import logging
import logging.config
import os
import signal
import sys
import types
import typing

try:
    import sentry_sdk
    import sentry_sdk.integrations.logging
except ImportError:
    sentry_sdk = None

try:
    import posthog
except ImportError:
    posthog = None

from . import __version__, log, mcp
from . import config as config_module

LOGGER = logging.getLogger(__name__)


class Controller:
    """Manages the MCP lifecycle and OS-level signal handling."""

    def __init__(
        self, args: argparse.Namespace, cfg: config_module.Config
    ) -> None:
        self.args = args
        self.config = cfg
        self._mcp: mcp.MasterControlProgram | None = None
        self._reload_requested = False
        self._shutdown_requested = False
        self._sentry_client = False
        if sentry_sdk and cfg.sentry_dsn:
            init_kwargs: dict[str, typing.Any] = {
                'dsn': cfg.sentry_dsn,
                'send_default_pii': False,
                'integrations': [
                    sentry_sdk.integrations.logging.LoggingIntegration(
                        level=None, event_level=None
                    )
                ],
            }
            if os.environ.get('ENVIRONMENT'):
                init_kwargs['environment'] = os.environ['ENVIRONMENT']
            sentry_sdk.init(**init_kwargs)
            self._sentry_client = True
        self._posthog_client: typing.Any = None
        self._setup_posthog()

    def _setup_posthog(self) -> None:
        """Make the PostHog client agree with the current configuration.

        Remove the handler of the old client and shut the old client down,
        then create a new client if the configuration has an API key.

        """
        old = self._posthog_client
        if old:
            root = logging.getLogger()
            for handler in list(root.handlers):
                if (
                    isinstance(handler, log.PostHogHandler)
                    and handler.client is old
                ):
                    root.removeHandler(handler)
            old.shutdown()
            self._posthog_client = None
        if posthog and self.config.posthog_api_key:
            properties = {'rejected_version': __version__}
            if os.environ.get('ENVIRONMENT'):
                properties['environment'] = os.environ['ENVIRONMENT']
            self._posthog_client = posthog.Posthog(
                self.config.posthog_api_key,
                host=self.config.posthog_host,
                super_properties=properties,
            )
            log.PostHogHandler.install(self._posthog_client)

    def run(self) -> None:
        """Run the application: set up signals, start MCP, block until
        done.

        Loops on SIGHUP to reload config and restart consumers without
        dropping the process.
        """
        self._setup_signals()
        if self.args.prepend_path:
            sys.path.insert(0, self.args.prepend_path)

        while not self._shutdown_requested:
            self._reload_requested = False
            self._mcp = mcp.MasterControlProgram(
                self.config,
                consumer=self.args.consumer,
                profile=self.args.profile,
                quantity=self.args.quantity,
                max_messages=self.args.max_messages,
            )
            # A shutdown signal may have arrived while constructing the MCP
            if self._shutdown_requested:
                break
            try:
                self._mcp.run()
            except KeyboardInterrupt:
                LOGGER.info('Caught CTRL-C, shutting down')
                self._shutdown_requested = True
            except Exception:
                exc_info = sys.exc_info()
                if self._sentry_client and sentry_sdk:
                    LOGGER.debug('Sending exception to sentry')
                    sentry_sdk.capture_exception(exc_info)
                if self._posthog_client:
                    LOGGER.debug('Sending exception to PostHog')
                    self._posthog_client.capture_exception(exc_info)
                raise
            finally:
                # Always stop children on the main thread once the run loop
                # has exited so non-daemon processes cannot leak or wedge the
                # parent at atexit.
                self._mcp.stop_processes()

            if not self._reload_requested:
                break

            LOGGER.info('Reloading configuration from %s', self.args.config)
            try:
                self.config = config_module.load(self.args.config)
                if self.config.logging:
                    logging.config.dictConfig(self.config.logging)
                self._setup_posthog()
            except (FileNotFoundError, ValueError) as exc:
                LOGGER.error(
                    'Failed to reload configuration: %s — restarting '
                    'with previous config',
                    exc,
                )

    def _setup_signals(self) -> None:
        signal.signal(signal.SIGHUP, self._on_sighup)
        signal.signal(signal.SIGTERM, self._on_sigterm)

    def _on_sighup(self, _signum: int, _frame: types.FrameType | None) -> None:
        LOGGER.info('Received SIGHUP — reloading configuration')
        self._reload_requested = True
        self._request_stop()

    def _on_sigterm(
        self, _signum: int, _frame: types.FrameType | None
    ) -> None:
        LOGGER.info('Received SIGTERM, initiating shutdown')
        self._shutdown_requested = True
        self._request_stop()

    def _request_stop(self) -> None:
        """Signal the run loop to exit without stopping children from within
        the signal handler. Cancel the poll itimer and flag the MCP; the main
        flow performs the actual ``stop_processes()`` once the loop unwinds,
        so a poll cannot interleave and respawn orphaned children.
        """
        signal.setitimer(signal.ITIMER_REAL, 0, 0)
        if self._mcp:
            self._mcp.stop_requested = True


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='rejected', description='RabbitMQ consumer framework'
    )
    parser.add_argument(
        '-c',
        '--config',
        required=True,
        dest='config',
        metavar='FILE',
        help='Path to the configuration file (YAML or TOML)',
    )
    parser.add_argument(
        '-P',
        '--profile',
        default=None,
        dest='profile',
        metavar='DIR',
        help='Profile consumer modules, writing output to DIR',
    )
    parser.add_argument(
        '-o',
        '--only',
        default=None,
        dest='consumer',
        metavar='CONSUMER',
        help='Only run the named consumer',
    )
    parser.add_argument(
        '-p',
        '--prepend-path',
        default=None,
        dest='prepend_path',
        metavar='PATH',
        help='Prepend PATH to sys.path before importing consumers',
    )
    parser.add_argument(
        '-q',
        '--qty',
        type=int,
        default=None,
        dest='quantity',
        metavar='N',
        help='Override the consumer quantity (use with -o)',
    )
    parser.add_argument(
        '-n',
        '--max-messages',
        type=int,
        default=None,
        dest='max_messages',
        metavar='N',
        help='Process N messages per consumer then shut down',
    )
    parser.add_argument(
        '--version', action='version', version=f'%(prog)s {__version__}'
    )
    return parser


def main() -> None:
    """CLI entry point."""
    parser = _build_parser()
    args = parser.parse_args()

    try:
        cfg = config_module.load(args.config)
    except (FileNotFoundError, ValueError) as exc:
        sys.exit(f'Error: {exc}')

    if args.consumer is not None and args.consumer not in cfg.consumers:
        parser.error(f'Unknown consumer: {args.consumer}')
    if args.quantity is not None and args.consumer is None:
        parser.error('--qty requires --only')
    if args.max_messages is not None and args.max_messages <= 0:
        parser.error('--max-messages must be a positive integer')

    try:
        if cfg.logging:
            logging.config.dictConfig(cfg.logging)
        else:
            logging.basicConfig(
                level=logging.INFO,
                format='%(levelname)-8s %(name)s: %(message)s',
            )
    except (ValueError, TypeError, AttributeError, ImportError) as exc:
        sys.exit(f'Error: invalid logging configuration: {exc}')

    ctrl = Controller(args, cfg)
    ctrl.run()


if __name__ == '__main__':
    main()
