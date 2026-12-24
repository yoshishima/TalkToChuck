import asyncio
import json
import logging
import threading
import unittest
from dataclasses import dataclass
from unittest.mock import AsyncMock, Mock, patch

from websockets.exceptions import ConnectionClosedError

from schwab.client import Client
from schwab.streaming import (
    StreamBufferOverflowError, StreamClient, StreamClosedError,
    UnexpectedResponseCode, UnparsableMessage)
from .utils import MockResponse, account_preferences


def frame(seq, service='LEVELONE_EQUITIES'):
    return {'data': [{'service': service, 'seq': seq, 'content': [{'1': seq}]}]}


class Socket:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.sent = asyncio.Event()
        self.closed = asyncio.Event()
        self.write = asyncio.Event()
        self.write.set()
        self.payload = None
        self.frames = []
        self.disconnect = False

    async def send(self, raw):
        self.sent.set()
        await self.write.wait()
        for item in self.frames:
            self.incoming.put_nowait(json.dumps(item))
        if self.disconnect:
            self.incoming.put_nowait(None)
            return
        replies = [dict(request, content={'code': 0})
                   for request in json.loads(raw)['requests']]
        self.incoming.put_nowait(json.dumps(dict(self.payload or {}, response=replies)))

    async def recv(self):
        data = await self.incoming.get()
        if data is None:
            raise ConnectionClosedError(None, None)
        return data

    async def close(self):
        await asyncio.sleep(0)
        self.closed.set()


class StreamIOTest(unittest.IsolatedAsyncioTestCase):
    async def test_example_logs_out_when_subscription_fails(self):
        from examples.streaming.level_one_equity import MyStreamConsumer

        consumer = MyStreamConsumer('key', 'secret', 'unused')
        client = consumer.stream_client = AsyncMock()
        client.level_one_equity_subs.side_effect = RuntimeError('subscribe failed')
        client.logout.side_effect = OSError('close failed')
        with self.assertLogs('examples.streaming.level_one_equity', level='WARNING'):
            with self.assertRaisesRegex(RuntimeError, 'subscribe failed'):
                await consumer.stream()
        client.logout.assert_awaited_once()

    def stream(self, **options):
        client = StreamClient(Mock(), **options)
        socket = client._socket = Socket()
        self.addAsyncCleanup(client._close_connection)
        return client, socket

    async def test_replies_before_close_preserve_subscription_state(self):
        for operation, expected in (('add', 'A,B,C'), ('remove', 'A'),
                                    ('rejected', 'A,B'), ('logout', 'A,B')):
            with self.subTest(operation=operation):
                client, socket = self.stream()
                await client.level_one_equity_subs(['A', 'B'])

                async def reply_and_close(raw):
                    request = json.loads(raw)['requests'][0]
                    request['content'] = {'code': 0}
                    if operation == 'rejected':
                        request['content'] = {'code': 9, 'msg': 'denied'}
                    socket.incoming.put_nowait(json.dumps({'response': [request]}))
                    socket.incoming.put_nowait(None)

                socket.send = reply_and_close
                # With a consumer waiting, the reader sees both frames before
                # the command resumes to process its acknowledgement.
                consumer = asyncio.create_task(client.handle_message())
                await asyncio.sleep(0)
                if operation == 'add':
                    await client.level_one_equity_add('C')
                elif operation == 'remove':
                    await client.level_one_equity_unsubs('B')
                elif operation == 'rejected':
                    with self.assertRaises(UnexpectedResponseCode):
                        await client.level_one_equity_unsubs('B')
                else:
                    await client.logout()
                with self.assertRaises(StreamClosedError):
                    await asyncio.wait_for(consumer, 1)
                await asyncio.wait_for(socket.closed.wait(), 1)

                client._client.get_user_preferences.return_value = MockResponse(
                    account_preferences(), 200)
                client._client.token_metadata.token = {'access_token': 'synthetic'}
                replacement = Socket()
                with patch('schwab.streaming.ws_client.connect',
                           new=AsyncMock(return_value=replacement)):
                    await client.login()
                with patch.object(replacement, 'send', wraps=replacement.send) as send:
                    await client.resubscribe()
                request = json.loads(send.await_args.args[0])['requests'][0]
                self.assertEqual(request['parameters']['keys'], expected)

    async def test_handler_logout_on_disconnect_or_overflow_leaves_no_cycle(self):
        for disconnect in (True, False):
            client, socket = self.stream(max_pending_messages=1)
            socket.disconnect = disconnect
            if not disconnect:
                socket.frames = [frame(1), frame(2)]
            socket.incoming.put_nowait(json.dumps(frame(0)))
            complete = asyncio.Event()

            async def handler(message):
                try:
                    await client.logout()
                finally:
                    complete.set()

            client.add_level_one_equity_handler(handler)
            await client.handle_message()
            await asyncio.wait_for(complete.wait(), 1)
            await asyncio.wait_for(socket.closed.wait(), 1)
            if client._reader_task:
                await asyncio.wait_for(asyncio.shield(client._reader_task), 1)
            self.assertFalse(client._handler_tasks)
            self.assertIsNone(client._reader_task)

    async def test_stalled_write_and_waiting_batch_are_bounded(self):
        client, socket = self.stream(response_timeout=0.05)
        socket.write.clear()
        first = asyncio.create_task(client.level_one_equity_subs('X'))
        await socket.sent.wait()
        batch = client.send_requests([dict(service='A', command='ADD', parameters={})])
        results = await asyncio.wait_for(
            asyncio.gather(first, batch, client.logout(), return_exceptions=True), 1)
        self.assertIsInstance(results[0], TimeoutError)
        self.assertIn('socket send', str(results[0]))
        for result in results[1:]:
            self.assertIsInstance(result, (TimeoutError, StreamClosedError))
        self.assertTrue(socket.closed.is_set())
        self.assertFalse(client._response_waiters)
        self.assertFalse(client._send_lock.locked())

    async def test_lock_timeout_does_not_poison_unsent_connection(self):
        client, socket = self.stream(response_timeout=0.03)
        for lock in (client._send_lock, client._subscription_locks['LEVELONE_EQUITIES']):
            async with lock:
                with self.assertRaisesRegex(TimeoutError, 'lock'):
                    await client.level_one_equity_subs('X')
            self.assertFalse(socket.sent.is_set())
            self.assertIs(client._socket, socket)
        await client.level_one_equity_subs('X')

    async def test_explicit_send_timeout_applies_to_login_and_batch(self):
        for login in (True, False):
            client, socket = self.stream(response_timeout=None, send_timeout=0.03)
            client._client.get_user_preferences.return_value = MockResponse(
                account_preferences(), 200)
            client._client.token_metadata.token = {'access_token': 'synthetic'}
            socket.write.clear()
            if login:
                client._socket = None
            with patch('schwab.streaming.ws_client.connect', new=AsyncMock(return_value=socket)):
                with self.assertRaisesRegex(TimeoutError, 'socket send'):
                    if login:
                        await asyncio.wait_for(client.login(), 1)
                    else:
                        await asyncio.wait_for(client.send_requests([
                            dict(service='A', command='SUBS', parameters={})]), 1)
            self.assertTrue(socket.closed.is_set())

    async def test_malformed_acknowledgements_cannot_complete_a_request(self):
        client, socket = self.stream(response_timeout=1)

        def response(request_id, code):
            return {'response': [{
                'requestid': request_id, 'service': 'LEVELONE_EQUITIES',
                'command': 'SUBS', 'content': {'code': code, 'msg': 'test'}}]}

        bad = [response(value, 0) for value in
               (False, True, 0.9, 0.0, -1, '+0', ' 0', '0_0', '\u0660')]
        bad.extend(response('0', code) for code in (False, True, 0.0, '0', None))
        # A real rejection following the malformed successes must win.
        async def send(raw):
            for reply in bad + [response(0, 9)]:
                socket.incoming.put_nowait(json.dumps(reply))

        socket.send = send
        with self.assertRaises(UnexpectedResponseCode):
            await client.level_one_equity_subs('X')
        self.assertFalse(client._subscriptions)
        for invalid in bad:
            with self.assertRaises(UnparsableMessage) as raised:
                await asyncio.wait_for(client.handle_message(), 1)
            self.assertEqual(json.loads(raised.exception.raw_msg), invalid)

    async def test_mixed_frame_overflow_fails_all_replies(self):
        for op in ('login', 'single', 'batch'):
            for by_bytes in (True, False):
                with self.subTest(op=op, by_bytes=by_bytes):
                    client, socket = self.stream(
                        max_pending_messages=1,
                        max_pending_message_bytes=64 if by_bytes else 8192)
                    client._client.get_user_preferences.return_value = MockResponse(
                        account_preferences(), 200)
                    client._client.token_metadata.token = {'access_token': 'synthetic'}
                    if not by_bytes:
                        socket.frames = [frame(0)]
                    socket.payload = frame(1)
                    with self.assertRaises(StreamBufferOverflowError):
                        if op == 'login':
                            client._socket = None
                            with patch('schwab.streaming.ws_client.connect',
                                       new=AsyncMock(return_value=socket)):
                                await client.login()
                        elif op == 'single':
                            await client.level_one_equity_subs('X')
                        else:
                            await client.send_requests([
                                dict(service=x, command='ADD', parameters={})
                                for x in ['A', 'B']])
                    self.assertFalse(client._subscriptions)
                    self.assertIsNone(client._socket)
                    with self.assertRaises(StreamBufferOverflowError):
                        await client.handle_message()
                    await asyncio.wait_for(socket.closed.wait(), 1)

    async def test_mixed_frame_byte_limit_applies_with_waiting_consumer(self):
        for payload in (frame(1), {'notify': [{'heartbeat': '123'}]}):
            with self.subTest(payload=payload):
                client, socket = self.stream(max_pending_message_bytes=64)
                socket.payload = payload
                seen = []
                client.add_level_one_equity_handler(seen.append)
                consumer = asyncio.create_task(client.handle_message())
                await asyncio.sleep(0)
                self.assertTrue(client._message_waiters)
                results = await asyncio.wait_for(asyncio.gather(
                    client.level_one_equity_subs('X'), consumer,
                    return_exceptions=True), 1)
                for result in results:
                    self.assertIsInstance(result, StreamBufferOverflowError)
                self.assertFalse(client._subscriptions)
                self.assertFalse(seen)
                self.assertIsNone(client._socket)

    async def test_bursts_share_loop_during_ack_and_drain(self):
        client, socket = self.stream()
        socket.frames = [frame(n) for n in range(64)]
        ticks = []
        seen = []
        client.add_level_one_equity_handler(lambda m: seen.append(m['seq']))

        async def observer():
            while True:
                ticks.append((len(client._overflow_items), len(seen)))
                await asyncio.sleep(0)

        tick = asyncio.create_task(observer())
        try:
            await client.level_one_equity_subs('X')
            for _ in socket.frames:
                await client.handle_message()
        finally:
            tick.cancel()
            await asyncio.gather(tick, return_exceptions=True)
        self.assertEqual(seen, list(range(64)))
        self.assertTrue(any(0 < n < 64 and i == 0 for n, i in ticks))
        self.assertTrue(any(0 < i < 64 for _, i in ticks))

    async def test_cancellation_during_sizing_preserves_the_consumed_frame(self):
        client, socket = self.stream()
        big = frame(17)
        big['data'][0]['content'] *= 5000
        socket.frames = [big]
        seen = []
        client.add_level_one_equity_handler(lambda msg: seen.append(msg['seq']))
        task = asyncio.create_task(client.level_one_equity_subs('X'))
        async with asyncio.timeout(2):
            while not client._measuring_frame:
                await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            await client.handle_message()
        self.assertEqual(seen, [17])

    async def test_cancelling_logout_does_not_interrupt_socket_close(self):
        client, socket = self.stream()
        closing = asyncio.Event()
        release = asyncio.Event()

        async def close():
            closing.set()
            await release.wait()
            socket.closed.set()

        socket.close = close
        logout = asyncio.create_task(client.logout())
        await asyncio.wait_for(closing.wait(), 1)
        logout.cancel()
        try:
            with self.assertRaises(asyncio.CancelledError):
                await logout
        finally:
            release.set()
        await asyncio.wait_for(socket.closed.wait(), 1)

    async def test_stalled_close_aborts_the_transport(self):
        client, socket = self.stream(shutdown_timeout=0.03)
        socket.transport = Mock(spec=asyncio.Transport)
        socket.close = asyncio.Event().wait
        await asyncio.wait_for(client.logout(), 1)
        socket.transport.abort.assert_called_once_with()

    async def test_saturated_sequential_quotes_do_not_block_account_activity(self):
        client, socket = self.stream(max_pending_handler_tasks=2,
                                     sequential_handler_services={'LEVELONE_EQUITIES'})
        release = asyncio.Event()
        calls = []

        async def quote(msg):
            await release.wait()
            calls.append(msg['seq'])

        client.add_level_one_equity_handler(quote)
        client.add_account_activity_handler(lambda msg: calls.append('acct'))
        for n in range(5):
            socket.incoming.put_nowait(json.dumps(frame(n)))
        socket.incoming.put_nowait(json.dumps(frame(6, 'ACCT_ACTIVITY')))
        async with asyncio.timeout(1):
            for _ in range(6):
                await client.handle_message()
            self.assertEqual(calls, ['acct'])
            self.assertEqual(client.pending_handler_counts()['LEVELONE_EQUITIES'], 5)
            release.set()
            while client.pending_handler_counts():
                await asyncio.sleep(0)
        self.assertEqual(calls, ['acct', 0, 1, 2, 3, 4])

    async def test_last_slot_taken_mid_entry_does_not_block_account_activity(self):
        for options in (
            {'handler_limits': {'LEVELONE_EQUITIES': 1, 'ACCT_ACTIVITY': 1}},
            {'sequential_handler_services': {'LEVELONE_EQUITIES'},
             'max_pending_handler_tasks': 1},
        ):
            with self.subTest(options=options):
                client, socket = self.stream(**options)
                account_seen = asyncio.Event()
                calls = []

                async def first(message):
                    await account_seen.wait()
                    calls.append(('first', message['seq']))
                    message['content'][0]['BID_PRICE'] = -1

                def second(message):
                    calls.append(('second', message['content'][0]['BID_PRICE']))

                client.add_level_one_equity_handler(first)
                client.add_level_one_equity_handler(second)
                client.add_account_activity_handler(lambda m: account_seen.set())
                socket.incoming.put_nowait(json.dumps({
                    'data': (frame(1)['data'] + frame(2)['data']
                             + frame(3, 'ACCT_ACTIVITY')['data'])}))
                async with asyncio.timeout(1):
                    await client.handle_message()
                    self.assertTrue(account_seen.is_set())
                    while client.pending_handler_counts():
                        await asyncio.sleep(0)
                self.assertEqual(calls, [('first', 1), ('second', 1),
                                         ('first', 2), ('second', 2)])

    async def test_service_limit_and_bounded_backlog(self):
        client, socket = self.stream(handler_limits={'LEVELONE_EQUITIES': 1},
                                     max_pending_messages=1)
        wait = asyncio.Event()
        client.add_level_one_equity_handler(lambda msg: wait.wait())
        for n in range(3):
            socket.incoming.put_nowait(json.dumps(frame(n)))
        await client.handle_message()
        await client.handle_message()
        with self.assertRaises(StreamBufferOverflowError):
            await client.handle_message()
        self.assertTrue(socket.closed.is_set())
        self.assertFalse(client.pending_handler_counts())

    async def test_close_does_not_wait_forever_for_handler_cleanup(self):
        client, socket = self.stream(shutdown_timeout=0.04)
        started = asyncio.Event()
        blocked = asyncio.Event()

        async def slow(msg):
            started.set()
            try:
                await blocked.wait()
            finally:
                await blocked.wait()

        client.add_level_one_equity_handler(slow)
        socket.incoming.put_nowait(json.dumps(frame(1)))
        await client.handle_message()
        await started.wait()
        try:
            await asyncio.wait_for(client.logout(), 1)
            self.assertTrue(socket.closed.is_set())
            self.assertFalse(client.pending_handler_counts())
        finally:
            blocked.set()

    async def test_handler_registration_uses_callable_identity(self):
        client, socket = self.stream()
        calls = []

        @dataclass
        class Receiver:
            def __call__(self, message):
                calls.append(id(self))

            def handle(self, message):
                calls.append(id(self))

        first, second = Receiver(), Receiver()
        self.assertEqual(first, second)
        builtin_calls = []
        for _ in range(2):
            client.add_level_one_equity_handler(first)
            client.add_level_one_equity_handler(second)
            client.add_level_one_equity_handler(first.handle)
            client.add_level_one_equity_handler(second.handle)
            client.add_level_one_equity_handler(builtin_calls.append)
        socket.incoming.put_nowait(json.dumps(frame(1)))
        await client.handle_message()
        self.assertEqual(calls, [id(first), id(second)] * 2)
        self.assertEqual(len(builtin_calls), 1)

    async def test_shared_future_releases_every_service_slot(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel):
                client, socket = self.stream(
                    max_pending_handler_tasks=1, handler_limits={'ACCT_ACTIVITY': 1})
                future = asyncio.get_running_loop().create_future()
                seen = []

                def handler(message):
                    seen.append(message['seq'])
                    return future if message['seq'] < 2 else None

                client.add_level_one_equity_handler(handler)
                client.add_account_activity_handler(handler)
                for n in range(4):
                    service = 'ACCT_ACTIVITY' if n % 2 else 'LEVELONE_EQUITIES'
                    socket.incoming.put_nowait(json.dumps(frame(n, service)))
                await client.handle_message()
                await client.handle_message()
                self.assertEqual(client.pending_handler_counts(),
                                 {'LEVELONE_EQUITIES': 1, 'ACCT_ACTIVITY': 1})
                if cancel:
                    future.cancel()
                else:
                    future.set_result(None)
                await asyncio.sleep(0)
                self.assertFalse(client.pending_handler_counts())
                async with asyncio.timeout(1):
                    await client.handle_message()
                    await client.handle_message()
                self.assertEqual(seen, [0, 1, 2, 3])

    async def test_handler_timeout_reports_and_releases_capacity(self):
        error = asyncio.get_running_loop().create_future()
        client, socket = self.stream(handler_timeout=0.03, on_handler_error=error.set_result)
        client.add_level_one_equity_handler(lambda msg: asyncio.Event().wait())
        socket.incoming.put_nowait(json.dumps(frame(1)))
        await client.handle_message()
        self.assertIsInstance(await asyncio.wait_for(error, 1), TimeoutError)
        self.assertFalse(client.pending_handler_counts())

    async def test_slow_logger_is_off_the_reader_and_queue_is_bounded(self):
        client, socket = self.stream()
        release = threading.Event()
        started = threading.Event()

        class BlockingHandler(logging.Handler):
            def emit(self, record):
                started.set()
                release.wait(3)

        handler = BlockingHandler()
        client.logger.addHandler(handler)
        try:
            socket.payload = {'notify': [{'service': 'ADMIN'}]}
            await asyncio.wait_for(client.level_one_equity_subs('X'), 1)
            self.assertTrue(await asyncio.to_thread(started.wait, 1))
            for i in range(80):
                client.logger.warning('test %s', i)
            self.assertGreater(client.dropped_diagnostics, 0)
        finally:
            release.set()
            client.logger.removeHandler(handler)
            await client.flush_diagnostics()

    async def test_sync_callback_offloading_and_default_preference_lookup(self):
        threads = []
        loop_thread = threading.get_ident()
        error = threading.Event()

        def handler(msg):
            threads.append(threading.get_ident())
            raise ValueError('example')

        def on_error(exc):
            threads.append(threading.get_ident())
            error.set()

        def preferences():
            threads.append(threading.get_ident())
            return MockResponse(account_preferences(), 200)

        http = Client('key', Mock(), token_metadata=Mock(token={'access_token': 'old'}))
        http.get_user_preferences = preferences
        client = StreamClient(http, offload_sync_handlers=True, on_handler_error=on_error)
        sock = Socket()
        client.add_level_one_equity_handler(handler)
        try:
            with patch('schwab.streaming.ws_client.connect', new=AsyncMock(return_value=sock)):
                await client.login()
            sock.incoming.put_nowait(json.dumps(frame(0)))
            await client.handle_message()
            self.assertTrue(await asyncio.to_thread(error.wait, 1))
            self.assertEqual(len(threads), 3)
            self.assertNotIn(loop_thread, threads)
        finally:
            await client._close_connection()
            http.close_session()
