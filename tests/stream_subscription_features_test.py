import asyncio
import unittest
from unittest.mock import AsyncMock, Mock

from schwab.streaming import StreamClient


class SubscriptionFieldTests(unittest.IsolatedAsyncioTestCase):
    async def test_add_reuses_last_acknowledged_view_fields(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        fields = client.LevelOneEquityFields
        await client.level_one_equity_subs(['AAPL'], fields=[fields.BID_PRICE])
        await client.view('LEVELONE_EQUITIES', ['AAPL'], fields=[
            fields.BID_PRICE, fields.ASK_PRICE, fields.LAST_PRICE])
        await client.level_one_equity_add(['MSFT'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'],
                         '0,1,2,3')

    async def test_failed_view_does_not_replace_add_fields(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        fields = client.LevelOneEquityFields
        await client.level_one_equity_subs(['AAPL'], fields=[fields.BID_PRICE])
        send.side_effect = [RuntimeError('failed'), None]
        with self.assertRaises(RuntimeError):
            await client.view('LEVELONE_EQUITIES', ['AAPL'],
                              fields=[fields.ASK_PRICE])
        await client.level_one_equity_add(['MSFT'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,1')

    async def test_view_fields_are_per_service_and_later_subs_replaces_them(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        equity = client.LevelOneEquityFields
        option = client.LevelOneOptionFields
        await client.level_one_equity_subs(['A'], fields=[equity.BID_PRICE])
        await client.level_one_option_subs(['OPT'], fields=[option.BID_PRICE])
        await client.view('LEVELONE_EQUITIES', ['A'], fields=[equity.ASK_PRICE])
        await client.level_one_option_add(['OTHER'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,2')
        await client.level_one_equity_subs(['A'], fields=[equity.LAST_PRICE])
        await client.level_one_equity_add(['B'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,3')

    async def test_partial_view_records_fields_from_acknowledged_chunk(self):
        client = StreamClient(Mock(), max_symbols_per_request=1)
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        fields = client.LevelOneEquityFields
        await client.level_one_equity_subs(['A', 'B'], fields=[fields.BID_PRICE])
        send.side_effect = [None, RuntimeError('failed'), None]
        with self.assertRaises(RuntimeError):
            await client.view('LEVELONE_EQUITIES', ['A', 'B'],
                              fields=[fields.ASK_PRICE])
        await client.level_one_equity_add(['C'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,2')
        self.assertEqual(client._subscriptions['LEVELONE_EQUITIES']['A'][1], (0, 2))
        self.assertEqual(client._subscriptions['LEVELONE_EQUITIES']['B'][1], (0, 1))

    async def test_add_reuses_successful_subscription_fields_per_service(self):
        client = StreamClient(Mock())
        client._socket = object()
        client._send_request_and_await_response = AsyncMock()
        field = client.LevelOneEquityFields.BID_PRICE
        await client.level_one_equity_subs(['AAPL'], fields=[field])
        await client.level_one_equity_add(['MSFT'])
        request = client._send_request_and_await_response.await_args.args[0]
        self.assertEqual(request['parameters']['fields'], '0,1')

    async def test_failed_subscription_does_not_replace_previous_fields(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        await client.level_one_equity_subs(['AAPL'], fields=[client.LevelOneEquityFields.BID_PRICE])
        send.side_effect = [RuntimeError('failed'), None]
        with self.assertRaises(RuntimeError):
            await client.level_one_equity_subs(['AAPL'], fields=[client.LevelOneEquityFields.ASK_PRICE])
        await client.level_one_equity_add(['MSFT'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,1')

class SubscriptionRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_replay_successful_subscriptions_and_removals(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        fields = client.LevelOneEquityFields
        await client.level_one_equity_subs(['A', 'B'], fields=[fields.BID_PRICE])
        await client.level_one_equity_add(['C'], fields=[fields.ASK_PRICE])
        await client.level_one_equity_unsubs(['B'])
        send.reset_mock()
        await client.resubscribe()
        requests = [call.args[0] for call in send.await_args_list]
        self.assertEqual([(r['command'], r['parameters']) for r in requests], [
            ('SUBS', {'keys': 'A', 'fields': '0,1'}),
            ('ADD', {'keys': 'C', 'fields': '0,2'})])

    async def test_replay_uses_current_account_key_and_keeps_registry_on_failure(self):
        client = StreamClient(Mock())
        client._socket = object()
        client._stream_correl_id = 'old'
        send = client._send_request_and_await_response = AsyncMock()
        await client.account_activity_sub()
        client._stream_correl_id = 'new'
        send.side_effect = RuntimeError('failed')
        with self.assertRaises(RuntimeError):
            await client.resubscribe()
        self.assertIn('ACCT_ACTIVITY', client._subscriptions)
        self.assertEqual(send.await_args.args[0]['parameters']['keys'], 'new')
        send.side_effect = None
        await client.resubscribe()

class SymbolChunkTests(unittest.IsolatedAsyncioTestCase):
    async def test_validates_deduplicates_and_chunks(self):
        client = StreamClient(Mock(), max_symbols_per_request=2)
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        with self.assertRaises(ValueError):
            await client.level_one_equity_subs([])
        with self.assertRaises(ValueError):
            await client.level_one_equity_subs(['A,'])
        await client.level_one_equity_subs(['A', 'B', 'A', 'C'], fields=[client.LevelOneEquityFields.BID_PRICE])
        requests = [call.args[0] for call in send.await_args_list]
        self.assertEqual([(r['command'], r['parameters']['keys']) for r in requests], [('SUBS', 'A,B'), ('ADD', 'C')])
        self.assertEqual([r['parameters']['fields'] for r in requests], ['0,1', '0,1'])
        self.assertEqual(list(client._subscriptions['LEVELONE_EQUITIES']), ['A', 'B', 'C'])

    async def test_partial_failure_records_only_acknowledged_chunks(self):
        client = StreamClient(Mock(), max_symbols_per_request=1)
        client._socket = object()
        client._send_request_and_await_response = AsyncMock(side_effect=[None, RuntimeError('failed')])
        with self.assertRaises(RuntimeError):
            await client.level_one_equity_subs(['A', 'B'])
        self.assertEqual(list(client._subscriptions['LEVELONE_EQUITIES']), ['A'])


class MessageSizeTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_and_override_are_forwarded(self):
        from unittest.mock import patch
        client = StreamClient(Mock())
        info = {'schwabClientCorrelId': 'c', 'schwabClientCustomerId': 'u',
                'schwabClientChannel': 'ch', 'schwabClientFunctionId': 'f',
                'streamerSocketUrl': 'wss://example.test'}
        with patch('schwab.streaming.ws_client.connect', new_callable=AsyncMock) as connect:
            await client._init_from_preferences({'streamerInfo': [info]}, {})
            self.assertEqual(connect.await_args.kwargs['max_size'], 4 * 1024 * 1024)
            await client._init_from_preferences({'streamerInfo': [info]}, {'max_size': None})
            self.assertIsNone(connect.await_args.kwargs['max_size'])

class StreamLoggingTests(unittest.IsolatedAsyncioTestCase):
    async def test_payload_logging_omits_account_activity_and_keeps_quote_fields(self):
        import json
        frame = {'data': [
            {'service': 'ACCT_ACTIVITY', 'content': [
                {'1': 'synthetic-account', '2': 'OrderEntryRequest',
                 '3': '{"orderId":"synthetic-order"}'}]},
            {'service': 'LEVELONE_EQUITIES', 'content': [{'key': 'XYZ', '1': 12.5}]},
        ]}
        client = StreamClient(Mock(), log_stream_payloads=True)
        client._socket = AsyncMock()
        client._socket.recv.return_value = json.dumps(frame)
        with self.assertLogs('schwab.streaming', level='DEBUG') as logs:
            self.assertEqual(await client._receive(), frame)
            await client.flush_diagnostics()
        message = '\n'.join(logs.output)
        self.assertIn('account activity omitted', message)
        self.assertIn('XYZ', message)
        self.assertNotIn('synthetic-account', message)
        self.assertNotIn('synthetic-order', message)

    async def test_data_summary_skips_payload_redaction(self):
        import json
        from unittest.mock import patch
        client = StreamClient(Mock())
        client._socket = AsyncMock()
        client._socket.recv.return_value = json.dumps({'data': [{'service': 'TEST', 'secret': 'private'}]})
        with patch('schwab.streaming.redact_json') as redact, self.assertLogs('schwab.streaming', level='DEBUG') as logs:
            await client._receive()
            await client.flush_diagnostics()
        redact.assert_not_called()
        self.assertIn('1 data entries', logs.output[0])
        self.assertNotIn('private', logs.output[0])

class DisconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_retry_during_handler_cleanup_fails_without_waiting_for_reader(self):
        import json
        from websockets.exceptions import ConnectionClosed
        from schwab.streaming import StreamClosedError

        client = StreamClient(Mock())
        socket = client._socket = AsyncMock()
        socket.recv.side_effect = [
            json.dumps({'data': [{'service': 'LEVELONE_EQUITIES', 'content': []}]}),
            ConnectionClosed(None, None),
        ]
        started = asyncio.Event()
        cleanup_started = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def handler(message):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleanup_started.set()
                await release_cleanup.wait()

        client.add_level_one_equity_handler(handler)
        await client.handle_message()
        await started.wait()
        with self.assertRaises(StreamClosedError):
            await client.handle_message()
        await cleanup_started.wait()
        reader = client._reader_task
        self.assertIsNotNone(reader)
        self.assertFalse(reader.done())
        try:
            for _ in range(3):
                with self.assertRaises(StreamClosedError):
                    await asyncio.wait_for(client.handle_message(), timeout=0.2)
            self.assertFalse(client._message_waiters)
        finally:
            release_cleanup.set()
            await asyncio.wait_for(asyncio.gather(reader, return_exceptions=True),
                                   timeout=1)

    async def test_recv_disconnect_closes_socket_and_normalizes_error(self):
        from websockets.exceptions import ConnectionClosed
        from schwab.streaming import StreamClosedError
        client = StreamClient(Mock())
        socket = client._socket = AsyncMock()
        socket.recv.side_effect = ConnectionClosed(None, None)
        with self.assertRaises(StreamClosedError) as error:
            await client.handle_message()
        self.assertIsInstance(error.exception.__cause__, ConnectionClosed)
        await asyncio.sleep(0)
        self.assertIsNone(client._socket)
        socket.close.assert_awaited_once()
        with self.assertRaises(StreamClosedError):
            await client.level_one_equity_subs(['A'])

    async def test_send_disconnect_normalizes_error(self):
        from websockets.exceptions import ConnectionClosed
        from schwab.streaming import StreamClosedError
        client = StreamClient(Mock())
        socket = client._socket = AsyncMock()
        socket.send.side_effect = ConnectionClosed(None, None)
        with self.assertRaises(StreamClosedError) as error:
            await client.level_one_equity_subs(['A'])
        self.assertIsInstance(error.exception.__cause__, ConnectionClosed)
        self.assertIsNone(client._socket)
        socket.close.assert_awaited_once()


class CooperativeDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_large_content_yields_and_preserves_single_dispatch(self):
        from schwab.streaming import _Handler, _PendingMessage
        client = StreamClient(Mock())
        seen = []
        client.add_level_one_equity_handler(seen.append)
        message = {'service': 'LEVELONE_EQUITIES', 'content': [{'1': index} for index in range(300)]}
        state = _PendingMessage({'data': [message]})
        ticks = []
        async def observer():
            ticks.append(len(seen))
        task = asyncio.create_task(client._dispatch_handlers('LEVELONE_EQUITIES', message, dispatch_state=state, label_message=True))
        observer_task = asyncio.create_task(observer())
        await asyncio.gather(task, observer_task)
        self.assertEqual(ticks, [0])
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0]['content'][299]['BID_PRICE'], 299)
        self.assertIn('1', message['content'][0])

class ProtocolFeatureTests(unittest.IsolatedAsyncioTestCase):
    async def test_view_updates_restored_fields(self):
        client = StreamClient(Mock())
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        f = client.LevelOneEquityFields
        await client.level_one_equity_subs(['A'], fields=[f.BID_PRICE])
        await client.view('LEVELONE_EQUITIES', ['A'], fields=[f.ASK_PRICE])
        self.assertEqual(send.await_args.args[0]['command'], 'VIEW')
        send.reset_mock()
        await client.resubscribe()
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,2')

    async def test_batch_routes_all_out_of_order_responses_and_preserves_data(self):
        import json
        client = StreamClient(Mock())
        socket = client._socket = AsyncMock()
        socket.recv.return_value = json.dumps({
            'response': [
                {'requestid': '1', 'service': 'B', 'command': 'Y', 'content': {'code': 0}},
                {'requestid': '0', 'service': 'A', 'command': 'X', 'content': {'code': 0}},
            ], 'data': [{'service': 'UNKNOWN', 'content': []}]})
        result = await client.send_requests([
            {'service': 'A', 'command': 'X', 'parameters': {}},
            {'service': 'B', 'command': 'Y', 'parameters': {}}])
        self.assertEqual([r['response'][0]['requestid'] for r in result], ['0', '1'])
        self.assertEqual(len(json.loads(socket.send.await_args.args[0])['requests']), 2)
        self.assertEqual(len(client._overflow_items), 1)
        await client.handle_message()
        self.assertNotIn('UNKNOWN', client._handlers)

class MixedFieldsTests(unittest.IsolatedAsyncioTestCase):
    async def test_mixed_numeric_strings_and_ints_are_normalized(self):
        client = StreamClient(Mock(), enforce_enums=False)
        client._socket = object()
        send = client._send_request_and_await_response = AsyncMock()
        await client.level_one_equity_subs(['A'], fields=[1, '2', '01', '0'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,1,2')
        await client.level_one_equity_add(['B'])
        self.assertEqual(send.await_args.args[0]['parameters']['fields'], '0,1,2')
