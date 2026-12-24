from contextlib import chdir
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from schwab import auth


class RelativeTokenPathTest(unittest.TestCase):
    def test_refresh_writes_to_original_directory(self):
        with tempfile.TemporaryDirectory() as folder, chdir(folder), \
                patch.object(auth, 'OAuth2Client') as session:
            path = Path('token.json')
            path.write_text(json.dumps({'creation_timestamp': 1, 'token': {}}))
            Path('other').mkdir()
            other_token = Path('other/token.json')
            other_token.write_text('unrelated')
            with auth.client_from_token_file(path, 'key', 'secret'):
                with chdir('other'):
                    session.call_args.kwargs['update_token']({'access_token': 'new'})
            self.assertEqual(json.loads(path.read_text())['token']['access_token'], 'new')
            self.assertEqual(other_token.read_text(), 'unrelated')

    def test_login_binds_path_before_user_interaction(self):
        callback = 'https://127.0.0.1:8182'
        for login in (auth.client_from_manual_flow, auth.client_from_login_flow):
            processes = Mock()
            processes.get_context.return_value = processes
            processes.Queue.return_value.get.return_value = callback
            with self.subTest(login=login), tempfile.TemporaryDirectory() as folder, \
                    chdir(folder), patch.dict('sys.modules', multiprocess=processes), \
                    patch('psutil.Process'), patch('webbrowser.get'), \
                    patch.object(auth, '_wait_for_callback_server'), \
                    patch.object(auth, 'OAuth2Client') as session, \
                    patch('builtins.print'), patch('builtins.input', return_value=callback), \
                    patch.object(auth, 'get_auth_context') as context:
                original = Path.cwd() / 'token.json'
                Path('other').mkdir()
                def begin_login(*args):
                    os.chdir('other')
                    return auth.AuthContext(callback, 'https://example.invalid', 'state')
                context.side_effect = begin_login
                session.return_value.fetch_token.return_value = {'access_token': 'new'}
                with login('key', 'secret', callback, 'token.json'):
                    self.assertEqual(json.loads(original.read_text())['token']['access_token'], 'new')
                    self.assertFalse(Path('token.json').exists())


class TokenReplaceRetryTest(unittest.TestCase):
    def test_transient_windows_permission_error_is_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'token.json')
            replace = os.replace
            with patch.object(auth.os, 'replace') as mocked:
                def attempt(source, destination):
                    effect = next(attempt.effects)
                    if effect:
                        raise effect
                    replace(source, destination)
                attempt.effects = iter([PermissionError('busy'), None])
                mocked.side_effect = attempt
                with patch.object(auth.os, 'name', 'nt'), patch.object(auth.time, 'sleep'):
                    getattr(auth, '__make_update_token_func')(path)({'token': 'new'})
            with open(path) as token_file:
                self.assertEqual({'token': 'new'}, json.load(token_file))
            self.assertEqual(2, mocked.call_count)

    def test_persistent_failure_is_bounded_and_preserves_old_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'token.json')
            with open(path, 'w') as token_file:
                token_file.write('old')
            with patch.object(auth.os, 'replace', side_effect=PermissionError), \
                    patch.object(auth.os, 'name', 'nt'), patch.object(auth.time, 'sleep'):
                with self.assertRaises(PermissionError):
                    getattr(auth, '__make_update_token_func')(path)({'token': 'new'})
            with open(path) as token_file:
                self.assertEqual('old', token_file.read())
            self.assertEqual(['token.json'], os.listdir(directory))
