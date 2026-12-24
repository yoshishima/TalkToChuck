import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time
import unittest
from unittest.mock import Mock, patch

import httpx2

from schwab import auth
from schwab.client import Client, OrderInFlight


def make_client(handler, *, asynchronous, writer=None, **options):
    name = 'AsyncOAuth2Client' if asynchronous else 'OAuth2Client'
    session = getattr(auth, name)

    def factory(*args, **kwargs):
        return session(*args, **kwargs, trust_env=False,
                       transport=httpx2.MockTransport(handler))

    def load():
        return {'creation_timestamp': 1, 'token': {
            'access_token': 'old', 'refresh_token': 'refresh',
            'expires_at': 1, 'token_type': 'Bearer'}}

    with patch.object(auth, name, factory):
        return auth.client_from_access_functions(
            'key', 'secret', load, writer or Mock(), asyncio=asynchronous, **options)


def token_response():
    return httpx2.Response(200, json={
        'access_token': 'new', 'refresh_token': 'renewed',
        'expires_in': 1800, 'token_type': 'Bearer'})


class AsyncOrderSnapshotTest(unittest.IsolatedAsyncioTestCase):
    async def test_dictionary_is_copied_before_scheduling_and_token_refresh(self):
        for method in ('place_order', 'replace_order', 'preview_order'):
            with self.subTest(method=method):
                refreshing, release = asyncio.Event(), asyncio.Event()
                sent = []

                async def handle(request):
                    if str(request.url) == auth.TOKEN_ENDPOINT:
                        refreshing.set()
                        await release.wait()
                        return token_response()
                    sent.append(json.loads(request.content))
                    return httpx2.Response(201)

                async with make_client(handle, asynchronous=True) as client:
                    leg = {'quantity': 1}
                    if method == 'preview_order':
                        order = {'orderStrategy': {'orderLegs': [leg]}}
                    else:
                        order = {'orderLegCollection': [leg]}
                    expected = json.loads(json.dumps(order))
                    args = ('acct', 7, order) if method == 'replace_order' else ('acct', order)
                    operation = getattr(client, method)(*args)
                    leg['quantity'] = 2
                    task = asyncio.create_task(operation)
                    try:
                        await asyncio.wait_for(refreshing.wait(), 2)
                        leg['quantity'] = 9
                    finally:
                        release.set()
                        await task
                    self.assertEqual(sent, [expected])


class OrderWorkerTest(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_when_worker_pool_is_full(self):
        client = Client('key', Mock())
        client.configure_order_requests(min_interval=0.001)
        client._paced_order_workers.shutdown()
        client._paced_order_workers = ThreadPoolExecutor(max_workers=1)
        active, release, queued = threading.Event(), threading.Event(), threading.Event()
        submit = client._paced_order_workers.submit

        def post(*args, **kwargs):
            active.set()
            release.wait(3)
            return httpx2.Response(201)

        def enqueue(*args, **kwargs):
            worker = submit(*args, **kwargs)
            queued.set()
            return worker

        client.session.post.side_effect = post
        first = asyncio.create_task(client.async_place_order('a', {}))
        try:
            self.assertTrue(await asyncio.to_thread(active.wait, 1))
            with patch.object(client._paced_order_workers, 'submit', side_effect=enqueue):
                second = asyncio.create_task(client.async_replace_order('a', 1, {}))
                self.assertTrue(await asyncio.to_thread(queued.wait, 1))
                second.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await second
        finally:
            release.set()
            await first
            await asyncio.to_thread(client.close_session)
        client.session.put.assert_not_called()

    async def test_unpaced_shutdown_preserves_inflight_result(self):
        client = Client('key', Mock())
        active, release = threading.Event(), threading.Event()

        def delete(*args, **kwargs):
            active.set()
            release.wait(3)
            return httpx2.Response(200)

        client.session.delete.side_effect = delete
        task = asyncio.create_task(client.async_cancel_order(7, 'a'))
        try:
            self.assertTrue(await asyncio.to_thread(active.wait, 1))
            task.cancel()
            with self.assertRaises(OrderInFlight) as error:
                await task
            with self.assertRaises(TimeoutError):
                await asyncio.to_thread(client.close_session, timeout=0.01)
            client.session.close.assert_not_called()
            with self.assertRaises(RuntimeError):
                await client.async_place_order('a', {})
        finally:
            release.set()
            await asyncio.to_thread(client.close_session)
        self.assertEqual(error.exception.outcome.result().status_code, 200)
        client.session.close.assert_called_once()

    async def test_order_is_snapshotted_and_cancellable_during_refresh(self):
        for cancel in (True, False):
            started, release = threading.Event(), threading.Event()
            sent = []

            def handle(request):
                if str(request.url) == auth.TOKEN_ENDPOINT:
                    started.set()
                    release.wait(3)
                    return token_response()
                sent.append(json.loads(request.content))
                return httpx2.Response(201)

            client = make_client(handle, asynchronous=False)
            order = {'legs': [{'quantity': 1}]}
            task = asyncio.create_task(client.async_place_order('account', order))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 1))
                order['legs'][0]['quantity'] = 2
                if cancel:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)
                await asyncio.to_thread(client.close_session)
            self.assertEqual(sent, [] if cancel else [{'legs': [{'quantity': 1}]}])

    async def test_transport_pacing_after_slow_refresh(self):
        for asynchronous in (True, False):
            times = []

            def reply(req):
                times.append(time.perf_counter())
                return httpx2.Response(201)

            async def async_handler(req):
                if str(req.url) == auth.TOKEN_ENDPOINT:
                    await asyncio.sleep(0.1)
                    return token_response()
                return reply(req)

            def sync_handler(req):
                if str(req.url) == auth.TOKEN_ENDPOINT:
                    time.sleep(0.1)
                    return token_response()
                return reply(req)

            client = make_client(async_handler if asynchronous else sync_handler,
                                 asynchronous=asynchronous)
            client.configure_order_requests(min_interval=0.025)
            try:
                place = client.place_order if asynchronous else client.async_place_order
                await asyncio.gather(*(place('acct', {}) for _ in range(3)))
            finally:
                if asynchronous:
                    await client.close_async_session()
                else:
                    await asyncio.to_thread(client.close_session)
            self.assertEqual(len(times), 3)
            for previous, current in zip(times, times[1:]):
                self.assertGreaterEqual(current - previous, 0.022)


class RefreshTest(unittest.IsolatedAsyncioTestCase):
    async def test_optional_cooldown_never_sends_an_expired_token(self):
        calls = []

        def fail(request):
            calls.append(request.url.path)
            return httpx2.Response(503, json={'message': 'unavailable'})

        async with make_client(fail, asynchronous=True) as client:
            client.configure_refresh_fallback(retry_cooldown=10)
            with self.assertRaises(httpx2.HTTPStatusError):
                await client.get_accounts()
            with self.assertRaises(auth.RefreshCooldownError):
                await client.get_accounts()
            self.assertEqual(calls, ['/v1/oauth/token'])
            client.session.token['expires_at'] = int(time.time()) + 120
            await client.get_accounts()
            self.assertEqual(calls[-1], '/trader/v1/accounts')
        self.assertTrue(client.session.is_closed)

    async def test_expired_token_failure_shared_and_next_request_retries(self):
        calls = []
        release = asyncio.Event()

        async def handle(request):
            calls.append(request.url.path)
            await release.wait()
            return httpx2.Response(503, json={'message': 'unavailable'})

        client = make_client(handle, asynchronous=True)
        try:
            tasks = [asyncio.create_task(client.get_accounts()) for _ in range(6)]
            await asyncio.sleep(0)
            release.set()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            self.assertTrue(all(isinstance(x, httpx2.HTTPStatusError) for x in results))
            self.assertEqual(calls, ['/v1/oauth/token'])
            with self.assertRaises(httpx2.HTTPStatusError):
                await client.get_accounts()
            self.assertEqual(len(calls), 2)
        finally:
            await client.close_async_session()

    def test_threads_share_expired_token_failure(self):
        barrier = threading.Barrier(4)
        local = threading.local()
        expired = {'expires_at': 1}

        class Session:
            @property
            def token(self):
                if not getattr(local, 'entered', False):
                    local.entered = True
                    barrier.wait(2)
                return expired

        session = Session()
        refresh = session.ensure_active_token = Mock(side_effect=httpx2.ReadTimeout('slow'))
        auth._install_refresh_fallback(session, asynchronous=False)
        with ThreadPoolExecutor(max_workers=4) as pool:
            attempts = [pool.submit(session.ensure_active_token) for _ in range(4)]
            for job in attempts:
                with self.assertRaises(httpx2.ReadTimeout):
                    job.result(2)
        refresh.assert_called_once()

    async def test_writer_reentry_is_rejected_and_storage_has_deadline(self):
        for reenter in (True, False):
            async def writer(*args, **kwargs):
                if reenter:
                    await client.get_accounts()
                else:
                    await asyncio.Event().wait()

            client = make_client(lambda request: token_response(), asynchronous=True,
                                 writer=writer, token_writer_timeout=0.1)
            try:
                with self.assertRaises(RuntimeError if reenter else TimeoutError):
                    await client.get_accounts()
            finally:
                await client.close_async_session()
