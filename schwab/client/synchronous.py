from .base import BaseClient
import asyncio
import contextvars
from concurrent.futures import Future, ThreadPoolExecutor
from copy import deepcopy
import time
import threading
import warnings
import httpx2


class OrderInFlight(asyncio.CancelledError):
    """Cancellation arrived after the send decision. The result is still available."""

    def __init__(self, outcome):
        super().__init__('Order may have been sent')
        self.outcome = outcome


class _Submission:
    def __init__(self):
        self.outcome = Future()
        self.admitted = threading.Event()
        self.worker = None

    def commit(self):
        # Future.cancel() and this transition are mutually exclusive.
        if not self.outcome.set_running_or_notify_cancel():
            raise asyncio.CancelledError()
        self.admitted.set()


class Client(BaseClient):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._refresh_control_lock = threading.Lock()
        self._refresh_stop = threading.Event()
        self._refresh_thread = None
        self._order_throttle_lock = threading.Lock()
        self._orders = threading.Condition()
        self._pending_orders = 0
        self._closing = False
        self._transport_pacing = isinstance(self.session, httpx2.Client)
        if self._transport_pacing:
            self.session.event_hooks['request'].append(self._before_send)
        # Threads start on demand. Both wrapper modes use the same owned pool.
        self._order_admissions = ThreadPoolExecutor(max_workers=1, thread_name_prefix='schwab-order-admission')
        self._order_worker_state = threading.local()
        self._paced_order_workers = ThreadPoolExecutor(thread_name_prefix='schwab-paced-order')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close_session()
        except Exception as error:
            if exc is None:
                raise
            exc.add_note(f'HTTP session cleanup also failed ({type(error).__name__})')

    def start_token_refresh(self):
        '''Start an optional background token refresh worker for this client.'''
        with self._refresh_control_lock:
            if self._closing:
                raise RuntimeError('Client is closing')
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

    def stop_token_refresh(self, *, timeout=None):
        '''Stop the worker, waiting for any in-flight refresh to finish.'''
        with self._refresh_control_lock:
            self._refresh_stop.set()
            worker = self._refresh_thread
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout)
            if worker.is_alive():
                raise TimeoutError('Token refresh is still running')

    def close_session(self, *, timeout=30.0):
        '''Drain accepted order wrappers and refresh before closing the pool.
        On timeout the session stays open for outstanding work. Retry close
        after it finishes. Pass None to wait indefinitely.'''
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._orders:
            self._closing = True
        self.stop_token_refresh(timeout=timeout)
        with self._orders:
            remaining = None if deadline is None else deadline - time.monotonic()
            if not self._orders.wait_for(lambda: not self._pending_orders, remaining):
                raise TimeoutError(f'{self._pending_orders} order workers outstanding')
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
        submission = _Submission()
        context = contextvars.copy_context()
        args = deepcopy(args)
        with self._orders:
            if self._closing:
                raise RuntimeError('Client is closing')
            self._pending_orders += 1
            if self._order_min_interval:
                try:
                    self._order_admissions.submit(
                        self._admit_order, submission, context, operation, args)
                except BaseException:
                    self._pending_orders -= 1
                    raise
            else:
                self._submit_worker(submission, context, operation, args)
        result = asyncio.wrap_future(submission.outcome)
        try:
            return await asyncio.shield(result)
        except asyncio.CancelledError:
            # Retrieve any late error even if the caller abandons the result.
            result.add_done_callback(lambda f: None if f.cancelled() else f.exception())
            if not submission.outcome.cancel():
                raise OrderInFlight(submission.outcome) from None
            if submission.worker is not None:
                submission.worker.cancel()
            raise

    def _admit_order(self, submission, context, operation, args):
        self._submit_worker(submission, context, operation, args)
        # Preserve FIFO admission without serializing HTTP response waits.
        submission.admitted.wait()

    def _submit_worker(self, submission, context, operation, args):
        outcome = submission.outcome

        def finished(worker):
            submission.admitted.set()
            with self._orders:
                self._pending_orders -= 1
                self._orders.notify_all()
            if outcome.cancelled():
                return
            # Validation, refresh or submission may fail before commit.
            if not outcome.running() and not outcome.set_running_or_notify_cancel():
                return
            try:
                outcome.set_result(worker.result())
            except BaseException as exc:
                outcome.set_exception(exc)

        def run():
            self._order_worker_state.submission = submission
            try:
                if outcome.cancelled():
                    return
                return context.run(operation, *args)
            finally:
                del self._order_worker_state.submission

        if outcome.cancelled():
            finished(None)
            return
        try:
            submission.worker = self._paced_order_workers.submit(run)
        except BaseException as exc:
            failed = Future()
            failed.set_exception(exc)
            finished(failed)
            return
        submission.worker.add_done_callback(finished)
        if outcome.cancelled():
            submission.worker.cancel()

    async def async_place_order(self, account_hash, order_spec):
        '''Run place_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.place_order, account_hash, order_spec)

    async def async_replace_order(self, account_hash, order_id, order_spec):
        '''Run replace_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.replace_order, account_hash, order_id, order_spec)

    async def async_cancel_order(self, order_id, account_hash):
        '''Run cancel_order in a worker thread without blocking the event loop.'''
        return await self._offload_order(self.cancel_order, order_id, account_hash)

    def _before_send(self, request):
        if request.method in ('POST', 'PUT', 'DELETE'):
            self._throttle_order(request.url.path)

    def _throttle_order(self, path):
        if not self._is_order_mutation(path):
            return
        submission = getattr(self._order_worker_state, 'submission', None)
        if not self._order_min_interval:
            if submission:
                submission.commit()
            return
        with self._order_throttle_lock:
            if self._last_order_request is not None:
                while True:
                    if submission and submission.outcome.cancelled():
                        raise asyncio.CancelledError()
                    delay = (self._last_order_request + self._order_min_interval
                             - time.perf_counter())
                    if delay <= 0:
                        break
                    time.sleep(min(delay, 0.05) if submission else delay)
            if submission:
                submission.commit()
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
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('POST', dest, data)

        if not self._transport_pacing:
            self._throttle_order(path)
        resp = self.session.post(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    def _put_request(self, path, data):
        self._warn_if_event_loop_running()
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('PUT', dest, data)

        if not self._transport_pacing:
            self._throttle_order(path)
        resp = self.session.put(dest, json=data)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp

    def _delete_request(self, path):
        self._warn_if_event_loop_running()
        dest = 'https://api.schwabapi.com' + path

        req_num = self._log_request('DELETE', dest)

        if not self._transport_pacing:
            self._throttle_order(path)
        resp = self.session.delete(dest)
        self._log_response(resp, req_num)
        self._check_order_response(path, resp)
        return resp
