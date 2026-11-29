import logging
import unittest

from schwab.debug import get_redacted_logger, LogRedactor
from schwab.utils import LazyLog
import schwab


class LazyLoggingTest(unittest.TestCase):
    def test_large_secret_matcher_preserves_longest_first_redaction(self):
        redactor = LogRedactor(max_transient_entries=1000)
        for index in range(200):
            redactor.register('unused-secret-{}'.format(index), 'OTHER',
                              persistent=False)
        redactor.register('abcde', 'LONG', persistent=False)
        redactor.register('bcdefgh', 'LONGER', persistent=False)
        redactor.register('abc', 'SHORT', persistent=False)
        self.assertEqual(redactor.redact('abcdefgh'),
                         'a<REDACTED LONGER>')
        redactor.register('another-secret', 'NEW', persistent=False)
        self.assertEqual(redactor.redact('another-secret'), '<REDACTED NEW>')

    def test_discarded_debug_record_is_not_rendered(self):
        logger = get_redacted_logger('schwab.test.lazy_filter')
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        handler = logging.NullHandler(level=logging.INFO)
        logger.addHandler(handler)
        rendered = []
        try:
            logger.debug('%s', LazyLog(lambda: rendered.append(True) or 'text'))
            self.assertEqual(rendered, [])
        finally:
            logger.removeHandler(handler)

    def test_exception_text_is_only_formatted_for_output(self):
        from unittest.mock import patch
        import io
        logger = get_redacted_logger('schwab.test.lazy_exception')
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        streams = [io.StringIO(), io.StringIO()]
        handlers = [logging.StreamHandler(stream) for stream in streams]
        handlers[1].setFormatter(logging.Formatter('%(message)s %(exc_text)s'))
        redactor = LogRedactor()
        redactor.register('test-credential', 'TOKEN')
        for handler in handlers:
            logger.addHandler(handler)
            handler.setLevel(logging.ERROR)
            self.addCleanup(logger.removeHandler, handler)
        with patch.object(schwab, 'LOG_REDACTOR', redactor), patch.object(
                logging.Formatter, 'formatException', autospec=True,
                side_effect=logging.Formatter.formatException) as render:
            try:
                raise ValueError('test-credential')
            except ValueError:
                logger.debug('discarded', exc_info=True)
                render.assert_not_called()
                logger.exception('reported')
            render.assert_called_once()
        for stream in streams:
            self.assertIn('ValueError: <REDACTED TOKEN>', stream.getvalue())
            self.assertNotIn('test-credential', stream.getvalue())

    def test_emitted_lazy_message_is_redacted(self):
        logger = get_redacted_logger('schwab.test.lazy_secret')
        secret = 'secret-for-lazy-logging-test'
        schwab.LOG_REDACTOR.register(secret, 'TOKEN')
        with self.assertLogs(logger, level='DEBUG') as captured:
            logger.debug('token: %s', LazyLog(lambda: secret))
        self.assertNotIn(secret, captured.output[0])
