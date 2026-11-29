import threading
import unittest
from unittest.mock import patch

from schwab.debug import LogRedactor


class RedactorThreadTest(unittest.TestCase):
    def test_registration_waits_for_in_progress_matching(self):
        redactor = LogRedactor()
        redactor.register('old-secret', 'old')
        matching = threading.Event()
        release_reader = threading.Event()
        registration_done = threading.Event()
        match_strings = redactor._matching_strings

        def pause_matching(msg):
            matching.set()
            if not release_reader.wait(5):
                raise AssertionError('redaction did not resume')
            yield from match_strings(msg)

        def register():
            redactor.register('new-secret', 'new')
            registration_done.set()

        with patch.object(redactor, '_matching_strings', side_effect=pause_matching):
            reader = threading.Thread(name='redact-worker',
                                      target=redactor.redact, args=('old-secret',))
            writer = threading.Thread(target=register)
            reader.start()
            try:
                self.assertTrue(matching.wait(5))
                writer.start()
                self.assertFalse(registration_done.wait(0.05))
            finally:
                release_reader.set()
                reader.join(5)
                if writer.ident is not None:
                    writer.join(5)
        self.assertTrue(registration_done.is_set())
        self.assertNotIn('new-secret', redactor.redact('new-secret'))
