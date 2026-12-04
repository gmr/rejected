"""Tests for rejected.log"""

import logging
import unittest
from unittest import mock

from rejected import exceptions, log


class PostHogHandlerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = mock.Mock()
        self.handler = log.PostHogHandler(self.client)
        self.logger = logging.getLogger('tests.posthog')
        self.logger.addHandler(self.handler)
        self.addCleanup(self.logger.removeHandler, self.handler)

    def log_error(self, error: Exception) -> None:
        try:
            raise error
        except Exception:
            self.logger.exception('Failed %s', 'here')

    def test_logged_exception_is_captured(self) -> None:
        self.log_error(ValueError('boom'))
        args, kwargs = self.client.capture_exception.call_args
        self.assertIsInstance(args[0][1], ValueError)
        self.assertEqual(
            kwargs['properties'],
            {'logger': 'tests.posthog', 'log_message': 'Failed here'},
        )

    def test_error_without_exception_is_not_captured(self) -> None:
        self.logger.error('no exception')
        self.client.capture_exception.assert_not_called()

    def test_rejected_exceptions_are_not_captured(self) -> None:
        for error in (
            exceptions.RejectedException('base'),
            exceptions.ConsumerException('consumer'),
            exceptions.MessageException('message'),
            exceptions.ProcessingException('processing'),
        ):
            self.log_error(error)
        self.client.capture_exception.assert_not_called()

    def test_install_adds_handler_once(self) -> None:
        root = logging.getLogger()
        self.addCleanup(
            lambda: [
                root.removeHandler(h)
                for h in list(root.handlers)
                if isinstance(h, log.PostHogHandler)
            ]
        )
        log.PostHogHandler.install(self.client)
        log.PostHogHandler.install(self.client)
        count = sum(isinstance(h, log.PostHogHandler) for h in root.handlers)
        self.assertEqual(count, 1)
