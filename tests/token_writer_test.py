import asyncio
import unittest
import threading

from schwab.auth import TokenMetadata, client_from_received_url
from .order_io_test import make_client, token_response


class TokenWriterTest(unittest.IsolatedAsyncioTestCase):
    async def test_single_argument_writers_handle_authlib_refresh(self):
        writes = []

        async def save(payload):
            writes.append(payload)

        for asynchronous, writer, offload in (
                (False, writes.append, False), (True, save, False),
                (True, writes.append, False), (True, writes.append, True)):
            with self.subTest(asynchronous=asynchronous, writer=writer, offload=offload):
                writes.clear()
                client = make_client(lambda request: token_response(),
                                     asynchronous=asynchronous, writer=writer,
                                     offload_sync_token_writer=offload)
                if asynchronous:
                    async with client:
                        await client.get_accounts()
                else:
                    with client:
                        await asyncio.to_thread(client.get_accounts)
                self.assertEqual(len(writes), 1)
                self.assertEqual(writes[0]['creation_timestamp'], 1)
                self.assertEqual(writes[0]['token']['refresh_token'], 'renewed')

    async def test_compatible_writer_receives_keyword_and_is_never_retried(self):
        calls = []

        def writer(payload, *, refresh_token=None):
            calls.append(refresh_token)
            raise TypeError('storage failed')

        async with make_client(lambda request: token_response(),
                               asynchronous=True, writer=writer) as client:
            with self.assertRaisesRegex(TypeError, 'storage failed'):
                await client.get_accounts()
        self.assertEqual(calls, ['refresh'])

    async def test_opt_in_offloads_writer(self):
        threads = []
        metadata = TokenMetadata('old', 123, lambda token: threads.append(
            threading.get_ident()))
        metadata.offload_sync_token_writer = True
        await metadata.async_wrapped_token_write_func()('new')
        self.assertNotEqual(threads, [threading.get_ident()])
        self.assertEqual(len(threads), 1)

    async def test_async_refresh_awaits_writer_and_propagates_errors(self):
        writes = []

        async def writer(token):
            writes.append(token)
            if token['token'] == 'bad':
                raise RuntimeError('storage failed')

        metadata = TokenMetadata('old', 123, writer)
        update = metadata.async_wrapped_token_write_func()
        await update('new')
        self.assertEqual(writes, [{'token': 'new', 'creation_timestamp': 123}])
        with self.assertRaisesRegex(RuntimeError, 'storage failed'):
            await update('bad')

    async def test_synchronous_paths_reject_async_writers(self):
        async def writer(token):
            pass

        metadata = TokenMetadata('old', 123, writer)
        with self.assertRaisesRegex(TypeError, 'synchronous token writer'):
            metadata.wrapped_token_write_func()('new')
        with self.assertRaisesRegex(TypeError, 'synchronous token writer'):
            client_from_received_url('key', 'secret', None, 'url', writer)
