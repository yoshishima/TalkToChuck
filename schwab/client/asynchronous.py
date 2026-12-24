from .base import BaseClient
import asyncio
import time
import httpx2


class AsyncClient(BaseClient):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._refresh_stop = None
        self._refresh_task = None
        self._order_throttle_lock = asyncio.Lock()
        self._transport_pacing = isinstance(self.session, httpx2.AsyncClient)
        if self._transport_pacing:
            self.session.event_hooks['request'].append(self._before_send)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        try:
            await self.close_async_session()
        except Exception as error:
            if exc is None:
                raise
            exc.add_note(f'HTTP session cleanup also failed ({type(error).__name__})')

    def start_token_refresh(self):
        '''Start an optional background refresh task on the current loop.'''
        if self._refresh_task is not None and not self._refresh_task.done():
            return
        self._refresh_stop = asyncio.Event()
        self._refresh_task = asyncio.create_task(AsyncClient._refresh_loop(self))

    async def _refresh_loop(self):
        while not self._refresh_stop.is_set():
            try:
                await asyncio.wait_for(self._refresh_stop.wait(),
                                       timeout=self._background_refresh_delay())
                return
            except TimeoutError:
                pass
            try:
                await self.session.ensure_active_token(self.session.token)
            except Exception as exc:
                self.logger.warning('Background token refresh failed (%s)',
                                    type(exc).__name__)
                try:
                    await asyncio.wait_for(self._refresh_stop.wait(), timeout=30.0)
                    return
                except TimeoutError:
                    pass
            else:
                if self._background_refresh_delay() == 0:
                    try:
                        await asyncio.wait_for(self._refresh_stop.wait(), timeout=30.0)
                        return
                    except TimeoutError:
                        pass

    async def stop_token_refresh(self):
        '''Stop the worker and wait for in-flight token writes to finish.'''
        from ..auth import TokenMetadata

        metadata = self.token_metadata
        if isinstance(metadata, TokenMetadata):
            metadata._check_writer_reentry()
        task = self._refresh_task
        if task is not None:
            self._refresh_stop.set()
            if task is not asyncio.current_task():
                await asyncio.shield(task)
        if isinstance(metadata, TokenMetadata):
            await metadata._drain_writes()

    async def close_async_session(self, *, timeout=30.0):
        '''Drain refresh and token writes before closing the session. If this
        wait times out, the writes continue. Retry closing after they finish.'''
        async with asyncio.timeout(timeout):
            await AsyncClient.stop_token_refresh(self)
            await self.session.aclose()

    async def _before_send(self, request):
        if request.method in ('POST', 'PUT', 'DELETE'):
            await AsyncClient._throttle_order(self, request.url.path)

    async def _throttle_order(self, path):
        if not self._is_order_mutation(path) or not self._order_min_interval:
            return
        async with self._order_throttle_lock:
            if self._last_order_request is not None:
                while True:
                    delay = (self._last_order_request + self._order_min_interval
                             - time.perf_counter())
                    if delay <= 0:
                        break
                    await asyncio.sleep(delay)
            self._last_order_request = time.perf_counter()

    async def _get_request(self, path, params):
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('GET', dest, params)

        attempt = 0
        while True:
            try:
                resp = await self.session.get(dest, params=params)
            except (httpx2.NetworkError, httpx2.TimeoutException) as exc:
                delay = self._get_transport_retry_delay(exc, dest, attempt)
                if delay is None:
                    raise
                await asyncio.sleep(delay)
                attempt += 1
                continue
            delay = self._get_retry_delay(resp, attempt)
            if delay is None:
                break
            await resp.aclose()
            await asyncio.sleep(delay)
            attempt += 1
        self._log_response(resp, req_num)
        return resp

    async def _post_request(self, path, data):
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('POST', dest, data)

        if not self._transport_pacing:
            await AsyncClient._throttle_order(self, path)
        resp = await self.session.post(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    async def _put_request(self, path, data):
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('PUT', dest, data)

        if not self._transport_pacing:
            await AsyncClient._throttle_order(self, path)
        resp = await self.session.put(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    async def _delete_request(self, path):
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('DELETE', dest)

        if not self._transport_pacing:
            await AsyncClient._throttle_order(self, path)
        resp = await self.session.delete(dest)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp
