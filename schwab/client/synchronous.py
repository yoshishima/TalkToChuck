from .base import BaseClient
import asyncio
import contextvars
from concurrent.futures import ThreadPoolExecutor
import time
import threading
import warnings
import httpx2


class Client(BaseClient):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._refresh_control_lock = threading.Lock()
        self._refresh_stop = threading.Event()
        self._refresh_thread = None
        self._order_throttle_lock = threading.Lock()
        # Threads are started on demand, only for paced async order wrappers.
        self._order_admissions = ThreadPoolExecutor(max_workers=1, thread_name_prefix='schwab-order-admission')
        self._order_worker_state = threading.local()
        self._paced_order_workers = ThreadPoolExecutor(thread_name_prefix='schwab-paced-order')

    def start_token_refresh(self):
        '''Start an optional background token refresh worker for this client.'''
        with self._refresh_control_lock:
            if self._refresh_thread is not None and self._refresh_thread.is_alive():
                return
            self._refresh_stop.clear()
            self._refresh_thread = threading.Thread(
                target=self._refresh_loop, name='schwab-token-refresh', daemon=True)
            self._refresh_thread.start()

    def _refresh_loop(self):
        while not self._refresh_stop.wait(self._background_refresh_delay()):
            try:
                self.session.ensure_active_token(self.session.token)
            except Exception as exc:
                self.logger.warning('Background token refresh failed (%s)',
                                    type(exc).__name__)
                if self._refresh_stop.wait(30.0):
                    break
            else:
                if self._background_refresh_delay() == 0 and self._refresh_stop.wait(30.0):
                    break

    def stop_token_refresh(self):
        '''Stop the worker, waiting for any in-flight refresh to finish.'''
        with self._refresh_control_lock:
            self._refresh_stop.set()
            worker = self._refresh_thread
        if worker is not None and worker is not threading.current_thread():
            worker.join()

    def close_session(self):
        '''Close the underlying HTTP session and its connection pool. The
        synchronous counterpart of :meth:`AsyncClient.close_async_session`.'''
        self.stop_token_refresh()
        self._order_admissions.shutdown(wait=True)
        self._paced_order_workers.shutdown(wait=True)
        self.session.close()

    @staticmethod
    def _warn_if_event_loop_running():
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        warnings.warn(
            'A synchronous Schwab client blocks the event loop; use AsyncClient '
            'or run the call in a worker thread.', RuntimeWarning, stacklevel=4)

    async def _offload_order(self, operation, *args):
        if not self._order_min_interval:
            return await asyncio.to_thread(operation, *args)
        loop = asyncio.get_running_loop()
        worker = await loop.run_in_executor(
            self._order_admissions, self._admit_order, contextvars.copy_context(),
            operation, args)
        return await asyncio.wrap_future(worker)

    def _admit_order(self, context, operation, args):
        # Feed workers in submission order. Start another only when its
        # predecessor can send, even if the previous HTTP response is slow.
        admitted = threading.Event()

        def run():
            self._order_worker_state.admitted = admitted
            try:
                return context.run(operation, *args)
            finally:
                del self._order_worker_state.admitted
                admitted.set()  # Validation or logging can fail before sending.

        worker = self._paced_order_workers.submit(run)
        admitted.wait()
        return worker

    def _order_ready_to_send(self):
        admitted = getattr(self._order_worker_state, 'admitted', None)
        if admitted is not None:
            admitted.set()

    async def async_place_order(self, account_hash, order_spec):
        '''Run place_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.place_order, account_hash, order_spec)

    async def async_replace_order(self, account_hash, order_id, order_spec):
        '''Run replace_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.replace_order, account_hash, order_id, order_spec)

    async def async_cancel_order(self, order_id, account_hash):
        '''Run cancel_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.cancel_order, order_id, account_hash)

    def _throttle_order(self, path):
        if not self._is_order_mutation(path) or not self._order_min_interval:
            return
        with self._order_throttle_lock:
            if self._last_order_request is not None:
                while True:
                    delay = (self._last_order_request + self._order_min_interval
                             - time.perf_counter())
                    if delay <= 0:
                        break
                    time.sleep(delay)
            self._last_order_request = time.perf_counter()

    def _get_request(self, path, params):
        self._warn_if_event_loop_running()
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('GET', dest, params)

        attempt = 0
        while True:
            try:
                resp = self.session.get(dest, params=params)
            except (httpx2.NetworkError, httpx2.TimeoutException) as exc:
                delay = self._get_transport_retry_delay(exc, dest, attempt)
                if delay is None:
                    raise
                time.sleep(delay)
                attempt += 1
                continue
            delay = self._get_retry_delay(resp, attempt)
            if delay is None:
                break
            resp.close()
            time.sleep(delay)
            attempt += 1
        self._log_response(resp, req_num)
        return resp

    def _post_request(self, path, data):
        self._warn_if_event_loop_running()
        self._throttle_order(path)
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('POST', dest, data)

        self._order_ready_to_send()
        resp = self.session.post(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    def _put_request(self, path, data):
        self._warn_if_event_loop_running()
        self._throttle_order(path)
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('PUT', dest, data)

        self._order_ready_to_send()
        resp = self.session.put(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    def _delete_request(self, path):
        self._warn_if_event_loop_running()
        self._throttle_order(path)
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('DELETE', dest)

        self._order_ready_to_send()
        resp = self.session.delete(dest)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp
