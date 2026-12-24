from abc import ABC, abstractmethod
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from enum import Enum
from types import BuiltinMethodType, MethodType, MethodWrapperType

import asyncio
import copy
import httpx2 as httpx
import inspect
import json
import logging
import math
import sys
import warnings

from websockets.asyncio import client as ws_client
from websockets.exceptions import ConnectionClosed

from .utils import EnumEnforcer, LazyLog
from .debug import get_redacted_logger, get_websocket_logger, redact_json
from .client.synchronous import Client


class StreamJsonDecoder(ABC):
    @abstractmethod
    def decode_json_string(self, raw):
        '''
        Parse a JSON-formatted string into a proper object. Any exception
        raised here is reported to consumers as :class:`UnparsableMessage`.
        '''
        raise NotImplementedError()


class NaiveJsonStreamDecoder(StreamJsonDecoder):
    def decode_json_string(self, raw):
        return json.loads(raw)


def get_logger():
    return get_redacted_logger(__name__)


_JSON_ATOMIC_TYPES = frozenset((str, int, float, bool, type(None)))


def _json_clone(obj):
    '''Deep-copy a decoded JSON tree.

    Exact ``dict`` and ``list`` instances are rebuilt directly; everything else
    (dict or list subclasses, tuples, ``Decimal``, custom objects) is copied
    with :func:`copy.deepcopy`, so values from custom decoders keep its
    semantics. Unlike ``deepcopy``, objects shared within one message are copied
    separately; ``json.loads`` never shares objects.
    '''
    cls = type(obj)
    if cls is dict:
        return {key: value if type(value) in _JSON_ATOMIC_TYPES
                else _json_clone(value)
                for key, value in obj.items()}
    if cls is list:
        return [value if type(value) in _JSON_ATOMIC_TYPES
                else _json_clone(value)
                for value in obj]
    if cls in _JSON_ATOMIC_TYPES:
        return obj
    return copy.deepcopy(obj)


def _copy_message(message):
    '''Independent deep copy of a message for one handler.'''
    try:
        return _json_clone(message)
    except RecursionError:
        # Cyclic structures can only come from custom decoders; deepcopy
        # handles them.
        return copy.deepcopy(message)


class _BaseFieldEnum(Enum):
    @classmethod
    def all_fields(cls):
        return list(cls)

    @classmethod
    def key_mapping(cls):
        # Read the cache from this class only. An inherited value would be
        # the mapping of a different enum.
        mapping = cls.__dict__.get('_key_mapping')
        if mapping is None:
            mapping = {str(enum.value): enum.name for enum in cls}
            cls._key_mapping = mapping
        return mapping

    @classmethod
    def relabel_message(cls, old_msg, new_msg):
        # Make a copy of the items so we can modify the dict during iteration
        key_mapping = cls.key_mapping()
        for old_key in list(old_msg):
            if old_key in key_mapping:
                new_key = key_mapping[old_key]
                new_msg[new_key] = new_msg.pop(old_key)

    @classmethod
    def relabeled_copy(cls, entry, copy_nested=None, *, key_mapping=None):
        '''Deep copy of a plain ``dict`` entry with numeric keys renamed.

        Produces the same keys, values and key order as deep-copying and then
        calling :meth:`relabel_message`: unmapped keys keep their order and are
        followed by renamed keys in their original order.
        '''
        if key_mapping is None:
            key_mapping = cls.key_mapping()
        # Most book levels and exchange quotes contain only numeric fields.
        unmapped = None
        mapped = {}
        for key, value in entry.items():
            new_key = key_mapping.get(key)
            if type(value) not in _JSON_ATOMIC_TYPES:
                value = (copy_nested(new_key or key, value) if copy_nested
                         else _json_clone(value))
            if new_key is None:
                if unmapped is None:
                    unmapped = {}
                unmapped[key] = value
            else:
                mapped[new_key] = value
        if unmapped is None:
            return mapped
        unmapped.update(mapped)
        return unmapped


class UnexpectedResponse(Exception):
    def __init__(self, response, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.response = response


class UnexpectedResponseCode(Exception):
    def __init__(self, response, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.response = response


class StreamClosedError(ConnectionError):
    '''The stream was closed or replaced while an operation was pending.'''


class StreamBufferOverflowError(StreamClosedError):
    '''The stream closed because its pending message buffer reached capacity.'''


class UnparsableMessage(Exception):
    def __init__(self, raw_msg, json_parse_exception, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.raw_msg = raw_msg
        self.json_parse_exception = json_parse_exception


class _Handler:
    def __init__(self, func, field_enum_type):
        self._func = func
        self._field_enum_type = field_enum_type

    def __call__(self, *args, **kwargs):
        return self._func(*args, **kwargs)

    def label_message(self, msg):
        '''Return a relabeled deep copy, leaving ``msg`` untouched so that a
        cancelled dispatch can resume from the original message.'''
        if 'content' not in msg:
            return msg
        if type(msg) is dict and type(msg['content']) is list:
            try:
                return self._relabeled_json_copy(msg)
            except RecursionError:
                pass
        # Custom container types, unusual content shapes and cyclic messages
        # keep the original deepcopy-then-relabel behaviour.
        new_msg = copy.deepcopy(msg)
        for idx in range(len(msg['content'])):
            self._field_enum_type.relabel_message(msg['content'][idx],
                                                  new_msg['content'][idx])
        return new_msg

    async def label_message_cooperatively(self, msg):
        # Specialized handlers may perform additional relabeling after the
        # base implementation; retain their existing behavior.
        if (type(self) is not _Handler or type(msg) is not dict
                or type(msg.get('content')) is not list
                or len(msg['content']) < 128):
            return self.label_message(msg)
        try:
            new_msg = {}
            for key, value in msg.items():
                if key == 'content':
                    content = []
                    for index, entry in enumerate(value):
                        if index and index % 128 == 0:
                            await asyncio.sleep(0)
                        if type(entry) is dict:
                            content.append(self._field_enum_type.relabeled_copy(entry))
                        else:
                            entry_copy = _json_clone(entry)
                            self._field_enum_type.relabel_message(entry, entry_copy)
                            content.append(entry_copy)
                    new_msg[key] = content
                elif type(value) in _JSON_ATOMIC_TYPES:
                    new_msg[key] = value
                else:
                    new_msg[key] = _json_clone(value)
            return new_msg
        except RecursionError:
            return self.label_message(msg)

    def _relabeled_json_copy(self, msg):
        # Copy and relabel in one pass instead of deep-copying first.
        field_enum = self._field_enum_type
        new_msg = {}
        for key, value in msg.items():
            if key == 'content':
                new_content = []
                for entry in value:
                    if type(entry) is dict:
                        new_content.append(field_enum.relabeled_copy(entry))
                    else:
                        entry_copy = _json_clone(entry)
                        field_enum.relabel_message(entry, entry_copy)
                        new_content.append(entry_copy)
                new_msg[key] = new_content
            elif type(value) in _JSON_ATOMIC_TYPES:
                new_msg[key] = value
            else:
                new_msg[key] = _json_clone(value)
        return new_msg


class _UnlabeledHandler(_Handler):
    '''Delivers entries as sent, for services without numeric field keys.'''
    def __init__(self, func):
        super().__init__(func, None)

    def label_message(self, msg):
        return msg


def _message_size_chunks(message):
    """Count retained bytes in bounded batches, counting shared objects once."""
    pending = [message.raw_msg if isinstance(message, UnparsableMessage) else message]
    seen = set()
    size = 0
    remaining = 2048
    while pending:
        if not remaining:
            yield size
            size = 0
            remaining = 2048
        remaining -= 1
        value = pending.pop()
        if id(value) in seen:
            continue
        seen.add(id(value))
        size += sys.getsizeof(value)
        if isinstance(value, dict):
            pending.extend(value.keys())
            pending.extend(value.values())
        elif isinstance(value, (list, tuple)):
            pending.extend(value)
    yield size


async def _measure_message(message, limit):
    size = 0
    for index, chunk in enumerate(_message_size_chunks(message)):
        if index:
            await asyncio.sleep(0)
        size += chunk
        if size > limit:
            raise StreamBufferOverflowError('Pending stream message byte limit exceeded')
    return size


class _PendingMessage(dict):
    '''A received message whose handler dispatch can resume after cancellation.'''
    def __init__(self, message):
        super().__init__(message)
        self.events = ([(entry, True) for entry in message.get('data', [])]
                       + [(entry, False) for entry in message.get('notify', [])])
        self.next_event = 0
        self.next_handler = 0
        self.handlers = None


class _BackgroundCalls:
    """Bound optional diagnostic work and preserve emission order."""

    def __init__(self):
        self.pending = deque(maxlen=64)
        self.dropped = 0
        self.worker = None

    def submit(self, func, *args, **kwargs):
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return func(*args, **kwargs)
        if len(self.pending) == self.pending.maxlen:
            self.dropped += 1
        self.pending.append((func, args, kwargs))
        if self.worker is None or self.worker.done():
            self.worker = loop.create_task(self._drain())

    async def _drain(self):
        while self.pending:
            func, args, kwargs = self.pending.popleft()
            try:
                await asyncio.to_thread(func, *args, **kwargs)
            except Exception as exc:
                asyncio.get_running_loop().call_exception_handler({
                    'message': 'Stream diagnostic callback failed', 'exception': exc})


class _BackgroundLogger(logging.LoggerAdapter):
    def __init__(self, logger, calls):
        super().__init__(logger, {})
        self.calls = calls

    def __getattr__(self, name):
        return getattr(self.logger, name)

    def log(self, level, msg, *args, **kwargs):
        if self.isEnabledFor(level):
            if kwargs.get('exc_info') is True:
                kwargs['exc_info'] = sys.exc_info()
            # The original logger still applies all its redaction filters.
            self.calls.submit(self.logger.log, level, msg, *args, **kwargs)


class StreamClient(EnumEnforcer):

    def __init__(self, client, *, account_id=None,
                 enforce_enums=True, ssl_context=None, response_timeout=30.0,
                 max_pending_handler_tasks=100, max_pending_messages=1000,
                 max_pending_message_bytes=32 * 1024 * 1024,
                 offload_sync_preferences=None, on_handler_error=None,
                 sequential_handler_services=(), copy_messages=True,
                 max_symbols_per_request=500, log_stream_payloads=False,
                 send_timeout=None, shutdown_timeout=5.0, handler_timeout=None,
                 handler_limits=None, offload_sync_handlers=False,
                 offload_logging=True):
        super().__init__(enforce_enums)

        if type(copy_messages) is not bool:
            raise ValueError('copy_messages must be a bool')
        self._copy_messages = copy_messages
        if type(log_stream_payloads) is not bool:
            raise ValueError('log_stream_payloads must be a bool')
        self._log_stream_payloads = log_stream_payloads
        if type(max_symbols_per_request) is not int or max_symbols_per_request <= 0:
            raise ValueError('max_symbols_per_request must be a positive int')
        self._max_symbols_per_request = max_symbols_per_request

        if on_handler_error is not None and (
                not callable(on_handler_error)
                or inspect.iscoroutinefunction(on_handler_error)
                or inspect.iscoroutinefunction(
                    getattr(on_handler_error, '__call__', None))):
            raise ValueError('on_handler_error must be a synchronous callable or None')
        self._on_handler_error = on_handler_error
        if isinstance(sequential_handler_services, str):
            raise ValueError('sequential_handler_services must be an iterable of service names')
        self._sequential_handler_services = frozenset(sequential_handler_services)
        if not all(isinstance(service, str) for service in self._sequential_handler_services):
            raise ValueError('sequential_handler_services must contain strings')
        self._service_handler_locks = {}

        if offload_sync_preferences is None:
            offload_sync_preferences = isinstance(client, Client)
        if type(offload_sync_preferences) is not bool:
            raise ValueError('offload_sync_preferences must be a bool')
        self._offload_sync_preferences = offload_sync_preferences

        if type(max_pending_messages) is not int or max_pending_messages <= 0:
            raise ValueError('max_pending_messages must be a positive int')
        self._max_pending_messages = max_pending_messages
        if type(max_pending_message_bytes) is not int or max_pending_message_bytes <= 0:
            raise ValueError('max_pending_message_bytes must be a positive int')
        self._max_pending_message_bytes = max_pending_message_bytes
        self._pending_message_bytes = 0
        self._measuring_frame = False

        if (type(max_pending_handler_tasks) is not int
                or max_pending_handler_tasks <= 0):
            raise ValueError('max_pending_handler_tasks must be a positive int')

        for name, value in (('response_timeout', response_timeout),
                            ('send_timeout', send_timeout),
                            ('shutdown_timeout', shutdown_timeout),
                            ('handler_timeout', handler_timeout)):
            if value is None and name != 'shutdown_timeout':
                continue
            if (type(value) not in (int, float) or not math.isfinite(value)
                    or value <= 0):
                raise ValueError(f'{name} must be a positive, finite number of seconds')
        self._send_timeout = send_timeout
        self._shutdown_timeout = shutdown_timeout
        self._handler_timeout = handler_timeout
        self._shutdown_task = None
        self._overflow_error = None
        self._drain_count = 0
        self._drain_started = 0
        if type(offload_sync_handlers) is not bool or type(offload_logging) is not bool:
            raise ValueError('offload_sync_handlers and offload_logging must be bools')
        self._offload_sync_handlers = offload_sync_handlers
        self._handler_limits = (dict(handler_limits) if handler_limits is not None
                                else {'ACCT_ACTIVITY': 8, 'ADMIN': 2})
        if any(not isinstance(k, str) or type(v) is not int or v <= 0
               for k, v in self._handler_limits.items()):
            raise ValueError('handler_limits must map service names to positive integers')
        self._service_slots = {}
        self._handler_capacity = defaultdict(list)
        self._dispatch_queues = {}
        self._dispatch_workers = set()
        self._deferred_count = 0
        self._deferred_bytes = 0

        if account_id is not None:
            warnings.warn(
                'account_id is deprecated and has no effect; streamer access '
                'is determined by Schwab user preferences. Remove this '
                'argument.',
                DeprecationWarning,
                stacklevel=2)

        self._ssl_context = ssl_context
        self._client = client

        # Set by the login() function
        self._stream_correl_id = None
        self._stream_customer_id = None
        self._stream_channel = None
        self._stream_function_id = None
        self._socket = None
        self._connection_lost = False

        # Internal fields
        self._request_id = 0
        self._last_subscription_fields = {}
        self._subscriptions = {}
        self._subscription_locks = defaultdict(asyncio.Lock)
        self._handlers = defaultdict(list)
        self._handler_tasks = set()
        self._max_pending_handler_tasks = max_pending_handler_tasks
        self._handler_slots = asyncio.Semaphore(max_pending_handler_tasks)
        self._event_loop = None
        self._connection_generation = 0
        self._response_timeout = response_timeout

        # When listening for responses, we sometimes encounter non-response
        # messages. Since this happens outside the context of the handler
        # dispatcher, we cannot handle these messages. However, we still need to
        # deliver these messages. This list records the messages that were read
        # from the stream but not handled yet. Messages should be read from this
        # list before they are read from the stream.
        self._overflow_items = deque()

        # Logging-related fields
        self.logger = get_logger()
        self._diagnostics = _BackgroundCalls()
        if offload_logging:
            self.logger = _BackgroundLogger(self.logger, self._diagnostics)
        self.request_number = 0

        # Initialize the JSON parser to be the naive parser which directly calls
        # ``json.loads``
        self.json_decoder = NaiveJsonStreamDecoder()
        self._send_lock = asyncio.Lock()
        self._login_lock = asyncio.Lock()
        self._dispatch_lock = asyncio.Lock()
        self._message_waiters = deque()
        self._response_waiters = {}
        self._reader_task = None
        self._inline_reads = 0

    def set_json_decoder(self, json_decoder):
        '''
        Sets a custom JSON decoder.

        :param json_decoder: Custom JSON decoder to use for to decode all
                             incoming JSON strings. See
                             :class:`StreamJsonDecoder` for details.
        '''
        if not isinstance(json_decoder, StreamJsonDecoder):
            raise ValueError('Custom JSON parser must be a subclass of ' +
                             'schwab.streaming.StreamJsonDecoder')
        self.json_decoder = json_decoder

    def req_num(self):
        self.request_number += 1
        return self.request_number

    async def _send(self, obj):
        if self._socket is None:
            self._raise_overflow()
            if self._connection_lost:
                raise StreamClosedError('Stream connection lost')
            raise ValueError(
                'Socket not open. Did you forget to call login()?')

        self.logger.debug('Send %s: Sending %s',
                self.req_num(), LazyLog(lambda: redact_json(obj, stream=True)))

        socket = self._socket
        try:
            await socket.send(json.dumps(obj))
        except ConnectionClosed as exc:
            if self._socket is socket:
                self._connection_lost = True
                await self._close_connection()
            raise StreamClosedError('Stream connection lost') from exc

    async def _receive(self):
        '''Read and decode one frame from the socket. Buffered messages are
        delivered by the reader loop, not here.'''
        if self._socket is None:
            self._raise_overflow()
            if self._connection_lost:
                raise StreamClosedError('Stream connection lost')
            raise ValueError(
                'Socket not open. Did you forget to call login()?')

        raw = await self._socket.recv()
        try:
            ret = self.json_decoder.decode_json_string(raw)
        except Exception as e:
            # Custom decoders may raise any exception type. Report every
            # decoding failure the same way so the reader keeps running.
            msg = ('Failed to parse stream message. The raw message is '
                   'available in raw_msg and may contain sensitive data.')
            raise UnparsableMessage(raw, e, msg) from e

        error = self._envelope_error(ret)
        if error is not None:
            cause = ValueError(error)
            raise UnparsableMessage(
                raw, cause, 'Invalid stream message envelope') from cause

        if ret.get('data') and not self._log_stream_payloads:
            self.logger.debug(
                'Receive %s: stream message with %s data entries',
                self.req_num(), len(ret['data']))
        else:
            self.logger.debug(
                'Receive %s: Returning message from stream: %s',
                self.req_num(), LazyLog(lambda: redact_json(ret, stream=True)))

        # Schwab may explain a stop or disconnect in a notification. Log it on
        # receipt, because a close read next discards undispatched messages.
        for entry in ret.get('notify', ()):
            if isinstance(entry, dict) and 'heartbeat' not in entry:
                self.logger.warning(
                    'Received stream notification: %s',
                    LazyLog(lambda entry=entry: redact_json(entry, stream=True)))

        return ret

    @staticmethod
    def _envelope_error(message):
        if not isinstance(message, dict):
            return 'Stream message must be an object'
        for key in ('data', 'notify'):
            if key in message and not isinstance(message[key], list):
                return '{} must be a list'.format(key)
        if 'response' not in message:
            return None
        responses = message['response']
        if (not isinstance(responses, list) or not responses
                or not isinstance(responses[0], dict)):
            return 'Response must be a nonempty list of objects'
        for response in responses:
            if not isinstance(response, dict):
                return 'Response must be a list of objects'
            # Converting arbitrary JSON values to int would truncate
            # fractional IDs and let booleans acknowledge requests 0 or 1.
            request_id = response.get('requestid')
            if (isinstance(request_id, str) and request_id.isascii()
                    and request_id.isdecimal()):
                try:
                    request_id = int(request_id)
                except ValueError:  # Exceeds Python's integer digit limit.
                    return 'Response request ID is invalid'
            if type(request_id) is not int or request_id < 0:
                return 'Response request ID is missing or invalid'
            content = response.get('content')
            if ('service' not in response or 'command' not in response
                    or not isinstance(content, dict)
                    or type(content.get('code')) is not int
                    or (content['code'] != 0 and 'msg' not in content)):
                return 'Response fields are missing or invalid'
        return None

    async def _init_from_preferences(self, prefs, websocket_connect_args):
        await self._close_connection()
        websocket_connect_args = dict(websocket_connect_args)
        websocket_connect_args.setdefault('logger', get_websocket_logger())
        websocket_connect_args.setdefault('max_size', 4 * 1024 * 1024)

        # Record streamer subscription keys
        stream_info = prefs['streamerInfo'][0]

        self._stream_correl_id = stream_info['schwabClientCorrelId']
        self._stream_customer_id = stream_info['schwabClientCustomerId']
        self._stream_channel = stream_info['schwabClientChannel']
        self._stream_function_id = stream_info['schwabClientFunctionId']

        # Initialize socket
        wss_url = stream_info['streamerSocketUrl']

        if self._ssl_context:
            websocket_connect_args['ssl'] = self._ssl_context

        self._socket = await ws_client.connect(
                wss_url, **websocket_connect_args)
        self._connection_lost = False
        self._overflow_error = None


    def _make_request(self, *, service, command, parameters):
        request_id = self._request_id
        self._request_id += 1

        request = {
            'service': service,
            'requestid': str(request_id),
            'command': command,
            'SchwabClientCustomerId': self._stream_customer_id,
            'SchwabClientCorrelId': self._stream_correl_id,
            'parameters': parameters,
        }

        return request, request_id

    def _validate_response(self, resp, request_id, service, command):
        if 'response' not in resp:
            raise UnexpectedResponse(resp, 'response payload missing')

        response = resp['response'][0]

        resp_request_id = int(response['requestid'])
        if resp_request_id != request_id:
            raise UnexpectedResponse(
                resp, 'unexpected requestid: {}'.format(resp_request_id))

        resp_service = response['service']
        if resp_service != service:
            raise UnexpectedResponse(
                resp, 'unexpected service: {}'.format(resp_service))

        resp_command = response['command']
        if resp_command != command:
            raise UnexpectedResponse(
                resp, 'unexpected command: {}'.format(resp_command))

        resp_code = response['content']['code']
        if resp_code != 0:
            raise UnexpectedResponseCode(
                resp,
                'unexpected response code: {}, msg is \'{}\''.format(
                    resp_code, response['content']['msg']))

    def _ensure_reader(self, *, eager=False):
        if self._reader_task is not None and not self._reader_task.done():
            return
        loop = asyncio.get_running_loop()
        # A ready websocket frame can satisfy the consumer in this turn.
        # Schedule normally after a burst so other loop tasks get a turn.
        if eager and self._inline_reads < 16 and loop.get_task_factory() is None:
            task = asyncio.eager_task_factory(loop, self._reader_loop())
            self._inline_reads = self._inline_reads + 1 if task.done() else 0
        else:
            task = loop.create_task(self._reader_loop())
            self._inline_reads = 0
        if not task.done():
            self._reader_task = task

    def _next_message_waiter(self):
        while self._message_waiters:
            waiter = self._message_waiters.popleft()
            if not waiter.done():
                return waiter
        return None

    def _has_message_waiters(self):
        while (self._message_waiters
                and self._message_waiters[0].done()):
            self._message_waiters.popleft()
        return bool(self._message_waiters)

    def _deliver_message(self, msg):
        waiter = self._next_message_waiter()
        if waiter is None:
            return False
        waiter.set_result(msg)
        return True

    async def _stop_reader(self, failure=None):
        task = self._reader_task
        if (task is not None and not task.done()
                and task is not asyncio.current_task()):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        self._fail_waiters(failure)

    def _fail_waiters(self, failure):
        delivered = False
        for waiters in (self._response_waiters.values(), self._message_waiters):
            for waiter in waiters:
                if not waiter.done():
                    waiter.set_exception(failure or StreamClosedError('Stream connection closed'))
                    delivered = True
        self._response_waiters.clear()
        self._message_waiters.clear()
        return delivered

    async def _stop_reader_if_idle(self):
        task = self._reader_task
        if (self._socket is not None and not self._measuring_frame
                and not self._response_waiters
                and not self._has_message_waiters()
                and task is not None and not task.done()
                and task is not asyncio.current_task()):
            # Cancelling a reader blocked in recv() must not lose or reorder
            # frames. websockets 17.3 fixed a fragmented-message cancellation
            # race; setup.py also requires the security fix in 17.4.
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

            # A waiter may have arrived while the cancelled reader task was
            # finishing. Ensure it is not left without a dispatcher.
            if self._response_waiters or self._has_message_waiters():
                self._ensure_reader()

    def _raise_overflow(self):
        if self._overflow_error is not None:
            raise StreamBufferOverflowError(self._overflow_error)

    async def _finish_close(self, socket, close_task, tasks):
        if close_task is not None:
            tasks.add(close_task)
        _, pending = await asyncio.wait(tasks, timeout=self._shutdown_timeout)
        if close_task in pending:
            transport = getattr(socket, 'transport', None)
            if isinstance(transport, asyncio.WriteTransport):
                transport.abort()
        for task in pending:
            # An uncooperative old handler must not occupy capacity on relogin.
            self._release_handler_capacity(task)
            task.cancel()
        if pending:
            self.logger.warning('Stream shutdown deadline reached with %s pending tasks',
                                len(pending))
        if close_task is not None and close_task.done() and not close_task.cancelled():
            try:
                close_task.result()
            except Exception:
                self.logger.exception('Failed to close the old stream socket')

    async def _close_connection(self, failure=None):
        owner = asyncio.current_task()
        if self._shutdown_task is not None and not self._shutdown_task.done():
            if owner not in self._handler_tasks and owner not in self._dispatch_workers:
                await asyncio.shield(self._shutdown_task)
            return
        self._connection_generation += 1
        socket, self._socket = self._socket, None
        # Detach the socket before waking callers. In particular, a handler
        # unwinding a request must never cancel and await this closing reader.
        self._overflow_items.clear()
        self._pending_message_bytes = 0
        self._service_handler_locks.clear()
        self._dispatch_queues.clear()
        self._deferred_count = self._deferred_bytes = 0
        handlers = (self._handler_tasks | self._dispatch_workers) - {owner}
        if self._reader_task is not None and self._reader_task is not owner:
            handlers.add(self._reader_task)
            self._reader_task = None
        close_task = asyncio.ensure_future(socket.close()) if socket is not None else None
        for task in handlers:
            task.cancel()
        self._fail_waiters(failure)
        if handlers or close_task is not None:
            shutdown = self._shutdown_task = asyncio.create_task(
                self._finish_close(socket, close_task, handlers))
            try:
                await asyncio.shield(shutdown)
            finally:
                if self._shutdown_task is shutdown and shutdown.done():
                    self._shutdown_task = None

    async def _queue_frame(self, message, *, mixed=False):
        # Ordinary data can go directly to a waiting consumer. Mixed frames
        # must fit the buffer budget before any reply can be acknowledged.
        if not mixed and not self._overflow_items and self._has_message_waiters():
            self._buffer_message(message, size=0)
            return
        if len(self._overflow_items) >= self._max_pending_messages:
            raise StreamBufferOverflowError('Pending stream message buffer is full')
        # Once recv() has consumed a frame, an idle reader must finish
        # queueing it even if the requesting task times out during sizing.
        self._measuring_frame = True
        try:
            size = await _measure_message(message, self._max_pending_message_bytes)
            self._buffer_message(message, size=size)
        finally:
            self._measuring_frame = False

    def _buffer_message(self, message, *, restore=False, size=None):
        if not restore and len(self._overflow_items) >= self._max_pending_messages:
            raise StreamBufferOverflowError('Pending stream message buffer is full')
        if size is None:
            size = sum(_message_size_chunks(message))
        if not restore and self._pending_message_bytes + size > self._max_pending_message_bytes:
            raise StreamBufferOverflowError('Pending stream message byte limit exceeded')
        if restore:
            self._overflow_items.appendleft((message, size))
        else:
            self._overflow_items.append((message, size))
        self._pending_message_bytes += size

    def _pop_buffered_message(self):
        message, size = self._overflow_items.popleft()
        self._pending_message_bytes -= size
        return message

    async def _reader_loop(self):
        self._reader_task = asyncio.current_task()
        generation = self._connection_generation
        loop = asyncio.get_running_loop()
        start = loop.time()
        reads = 0
        try:
            while True:
                delivered = False
                while self._overflow_items:
                    if not self._has_message_waiters():
                        break
                    self._deliver_message(self._pop_buffered_message())
                    delivered = True

                if (self._response_waiters and (
                        (self._dispatch_lock.locked() and (delivered or self._overflow_items))
                        or reads >= 16 or loop.time() - start >= 0.005)):
                    # A handler may need several turns to relabel a deep book.
                    # Share the loop while there is a dispatch in progress,
                    # including when recv() keeps returning immediately.
                    await asyncio.sleep(0)
                    start = loop.time()
                    reads = 0

                if (not self._response_waiters
                        and not self._has_message_waiters()):
                    return

                # Read acknowledgements even when data is queued. A
                # cancelled consumer may restore older data during recv.
                try:
                    reads += 1
                    msg = await self._receive()
                    if generation != self._connection_generation:
                        return
                except UnparsableMessage as exc:
                    if generation != self._connection_generation:
                        return
                    # Preserve FIFO delivery without failing acknowledgement
                    # waiters. The next message consumer raises this marker.
                    # Do not share this suspended reader frame with the
                    # consumer via the exception traceback: code that clears
                    # traceback frames can otherwise close the live reader.
                    exc.__traceback__ = None
                    await self._queue_frame(exc)
                    continue

                # Reserve capacity for the whole frame before resolving any
                # futures. Pure acknowledgements remain valid at capacity.
                if 'response' not in msg:
                    await self._queue_frame(msg)
                else:
                    if 'data' in msg or 'notify' in msg:
                        await self._queue_frame(
                            {k: v for k, v in msg.items() if k != 'response'},
                            mixed=True)
                    pending = self._response_waiters
                    if len(msg['response']) > 1:
                        pending = pending.copy()
                    replies = []
                    for response in msg['response']:
                        response_msg = {'response': [response]}
                        response_request_id = int(response['requestid'])
                        waiter = pending.pop(
                                response_request_id, None)

                        if waiter is not None and not waiter.done():
                            replies.append((waiter, response_msg))
                        elif response_request_id < self._request_id:
                            # This request was issued, but its waiter has
                            # already completed, timed out, or been cancelled.
                            # A late acknowledgement must not be mistaken for
                            # a stream message or a response to a newer request.
                            self.logger.warning(
                                    'Ignoring late response for request %s: '
                                    '%s',
                                    response_request_id,
                                    LazyLog(lambda msg=response_msg: redact_json(msg, stream=True)))
                        # Preserve the historical behavior for malformed or
                        # future response IDs: the sole request waiter receives
                        # the response and raises UnexpectedResponse during
                        # validation.
                        elif len(pending) == 1:
                            _, waiter = pending.popitem()
                            if not waiter.done():
                                replies.append((waiter, response_msg))
                        else:
                            self._buffer_message(response_msg)
                    self._response_waiters = pending
                    for waiter, response_msg in replies:
                        waiter.set_result(response_msg)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if generation != self._connection_generation:
                return
            if isinstance(exc, ConnectionClosed):
                self._connection_lost = True
                failure = StreamClosedError('Stream connection lost')
                failure.__cause__ = exc
                await self._close_connection(failure)
                return
            if isinstance(exc, StreamBufferOverflowError):
                self._overflow_error = str(exc)
                self.logger.error('Closing stream: pending message buffer is full')
                await self._close_connection(exc)
                return
            if not self._fail_waiters(exc):
                self.logger.exception('Stream reader failed without an active waiter')
        finally:
            if self._reader_task is asyncio.current_task():
                self._reader_task = None

    def _deadline(self):
        if self._response_timeout is not None:
            return asyncio.get_running_loop().time() + self._response_timeout

    @asynccontextmanager
    async def _command_lock(self, lock, stage):
        deadline = self._deadline()
        try:
            async with asyncio.timeout_at(deadline):
                await lock.acquire()
        except TimeoutError as exc:
            raise TimeoutError(f'Stream command timed out waiting for {stage}') from exc
        try:
            yield deadline
        finally:
            lock.release()

    async def _exchange(self, requests, deadline, *, login=False):
        generation = self._connection_generation
        loop = asyncio.get_running_loop()
        waiters = {int(req['requestid']): loop.create_future() for req in requests}
        self._response_waiters.update(waiters)
        stage = 'send lock'
        locked = False
        try:
            async with asyncio.timeout_at(deadline):
                await self._send_lock.acquire()
                locked = True
                if generation != self._connection_generation:
                    raise StreamClosedError('Stream connection replaced')
                if deadline is not None and loop.time() >= deadline:
                    raise TimeoutError()
                stage = 'socket send'
                async with asyncio.timeout(self._send_timeout):
                    await self._send({'requests': requests})
                stage = 'acknowledgement'
                if not login:
                    self._send_lock.release()
                    locked = False
                self._ensure_reader()
                if len(waiters) == 1:
                    results = [await next(iter(waiters.values()))]
                else:
                    results = await asyncio.gather(*waiters.values())
                if deadline is not None and loop.time() >= deadline:
                    raise TimeoutError()
                for req, result in zip(requests, results):
                    self._validate_response(result, int(req['requestid']),
                                            req['service'], req['command'])
                # The reader may have received a close immediately after the
                # replies. Unanswered waiters fail during close, but completed
                # commands must still update the subscription registry. Only
                # login requires the acknowledged socket to remain open.
                if login and generation != self._connection_generation:
                    self._raise_overflow()
                    raise StreamClosedError('Stream connection replaced')
                return results
        except (TimeoutError, asyncio.CancelledError) as exc:
            if stage == 'socket send' and generation == self._connection_generation:
                # An interrupted write can have partially reached the peer.
                self._connection_lost = True
                await self._close_connection()
            if isinstance(exc, TimeoutError):
                raise TimeoutError(f'Stream command timed out during {stage}') from exc
            raise
        finally:
            if locked:
                self._send_lock.release()
            for request_id, waiter in waiters.items():
                self._response_waiters.pop(request_id, None)
                if not waiter.done():
                    waiter.cancel()
                elif not waiter.cancelled():
                    waiter.exception()
            await self._stop_reader_if_idle()

    async def _send_request_and_await_response(
            self, request, request_id, service, command, *, deadline=None):
        if deadline is None:
            deadline = self._deadline()
        await self._exchange([request], deadline, login=command == 'LOGIN')

    async def send_requests(self, requests):
        '''Send raw service requests in one message and await all responses.

        Each item is a mapping with service, command and parameters keys.
        These low-level requests do not update the subscription registry.
        '''
        deadline = self._deadline()
        requests = list(requests)
        if not requests:
            raise ValueError('requests must not be empty')
        for item in requests:
            if (not isinstance(item, dict)
                    or not isinstance(item.get('service'), str)
                    or not isinstance(item.get('command'), str)
                    or not isinstance(item.get('parameters'), dict)):
                raise ValueError('each request needs service, command and parameters')
        batch = [self._make_request(service=item['service'], command=item['command'],
                                    parameters=item['parameters'])[0]
                 for item in requests]
        return await self._exchange(batch, deadline)

    async def _service_op(self, symbols, service, command, field_type=None,
                          *, fields=None):
        generation = self._connection_generation
        async with self._command_lock(
                self._subscription_locks[service], 'service lock') as deadline:
            if generation != self._connection_generation:
                raise StreamClosedError('Stream connection replaced')
            await self._service_chunks_locked(
                symbols, service, command, field_type, fields=fields, deadline=deadline)

    async def _service_chunks_locked(self, symbols, service, command, field_type,
                                     *, fields=None, converted=False, record=True, deadline=None):
        generation = self._connection_generation
        if self._socket is None:
            self._raise_overflow()
            if self._connection_lost:
                raise StreamClosedError('Stream connection lost')
            raise ValueError('Socket not open. Did you forget to call login()?')
        if isinstance(symbols, str):
            symbols = [symbols]
        else:
            symbols = list(symbols)
        if any(not isinstance(s, str) for s in symbols):
            raise ValueError('symbols must be nonempty strings')
        symbols = [part for symbol in symbols for part in symbol.split(',')]
        if not symbols:
            raise ValueError('symbols must not be empty')
        if any(not s.strip() for s in symbols):
            raise ValueError('symbols must be nonempty strings')
        symbols = list(dict.fromkeys(symbols))
        if fields is not None and not isinstance(fields, (str, Enum)):
            fields = tuple(fields)
        for offset in range(0, len(symbols), self._max_symbols_per_request):
            if generation != self._connection_generation:
                raise StreamClosedError('Stream connection replaced')
            chunk = symbols[offset:offset + self._max_symbols_per_request]
            chunk_command = 'ADD' if command == 'SUBS' and offset else command
            await self._service_op_locked(
                chunk, service, chunk_command, field_type, fields=fields,
                converted=converted, record=record, deadline=deadline)

    async def _service_op_locked(self, symbols, service, command, field_type=None,
                                 *, fields=None, converted=False, record=True, deadline=None):
        if isinstance(symbols, str):
            symbols = [symbols]
        else:
            symbols = list(symbols)

        if field_type is not None:
            previous_fields = False
            if fields is None:
                previous = self._last_subscription_fields.get(service)
                if command == 'ADD' and previous is not None:
                    fields = previous
                    previous_fields = True
                else:
                    fields = field_type.all_fields()

            if not previous_fields and not converted:
                fields = self.convert_enum_iterable(fields, field_type)
            if not fields:
                raise ValueError(
                    'fields must not be empty; pass None to request all fields')
            # Converted values are deduplicated so a required field that was
            # also passed as a raw value is not requested twice.
            fields = [int(value) if isinstance(value, str) and value.isdecimal()
                      else value for value in fields]
            fields = sorted(set(fields), key=lambda value: (
                (0, value) if type(value) is int else (1, str(value))))

        # Check the connection before formatting keys: some keys, such as the
        # account activity key, only exist after login.
        if self._socket is None:
            raise ValueError(
                'Socket not open. Did you forget to call login()?')

        parameters = {
            'keys': ','.join(symbols)
        }
        if field_type is not None:
            parameters['fields'] = ','.join(str(f) for f in fields)

        request, request_id = self._make_request(
            service=service, command=command,
            parameters=parameters)

        await self._send_request_and_await_response(
                request, request_id, service, command, deadline=deadline)
        if record:
            if command in ('SUBS', 'ADD'):
                if command == 'SUBS' or service not in self._subscriptions:
                    self._subscriptions[service] = {}
                values = tuple(fields) if field_type is not None else None
                for symbol in symbols:
                    self._subscriptions[service][symbol] = (field_type, values)
                if command == 'SUBS' and field_type is not None:
                    self._last_subscription_fields[service] = values
            elif command == 'VIEW' and field_type is not None:
                values = tuple(fields)
                for symbol in symbols:
                    if symbol in self._subscriptions.get(service, {}):
                        self._subscriptions[service][symbol] = (field_type, values)
                self._last_subscription_fields[service] = values
            elif command == 'UNSUBS' and service in self._subscriptions:
                if service == 'ACCT_ACTIVITY':
                    self._subscriptions[service].clear()
                else:
                    for symbol in symbols:
                        self._subscriptions[service].pop(symbol, None)
                if not self._subscriptions[service]:
                    del self._subscriptions[service]
                    self._last_subscription_fields.pop(service, None)

    async def resubscribe(self):
        '''Restore acknowledged subscriptions after a successful login.

        Failures leave the registry intact so the caller can retry. A request
        that timed out before its acknowledgement may need reconciliation.
        '''
        generation = self._connection_generation
        for service in list(self._subscriptions):
            async with self._command_lock(
                    self._subscription_locks[service], 'service lock') as deadline:
                if generation != self._connection_generation:
                    raise StreamClosedError('Stream connection replaced')
                entries = self._subscriptions.get(service, {})
                groups = {}
                for symbol, spec in entries.items():
                    if service == 'ACCT_ACTIVITY':
                        symbol = self._stream_correl_id
                    groups.setdefault(spec, []).append(symbol)
                for index, ((field_type, fields), symbols) in enumerate(groups.items()):
                    if generation != self._connection_generation:
                        raise StreamClosedError('Stream connection replaced')
                    await self._service_chunks_locked(
                        symbols, service, 'SUBS' if index == 0 else 'ADD',
                        field_type, fields=fields, converted=True, record=False, deadline=deadline)

    async def view(self, service, symbols, *, fields):
        '''Change fields for symbols on a level-one service.'''
        field_types = {
            'LEVELONE_EQUITIES': self.LevelOneEquityFields,
            'LEVELONE_OPTIONS': self.LevelOneOptionFields,
            'LEVELONE_FUTURES': self.LevelOneFuturesFields,
            'LEVELONE_FOREX': self.LevelOneForexFields,
            'LEVELONE_FUTURES_OPTIONS': self.LevelOneFuturesOptionsFields,
        }
        if service not in field_types:
            raise ValueError('unsupported service for VIEW')
        field_type = field_types[service]
        if fields is None:
            raise ValueError('fields must be specified for VIEW')
        fields = self._with_required_field(fields, field_type.SYMBOL)
        await self._service_op(symbols, service, 'VIEW', field_type, fields=fields)

    @staticmethod
    def _with_required_field(fields, required_field):
        if not fields:
            return fields
        fields = list(fields)
        if required_field not in fields:
            fields.append(required_field)
        return fields

    def pending_handler_counts(self):
        """Return active and queued handler counts by wire service name."""
        counts = defaultdict(int)
        for reservations in self._handler_capacity.values():
            for service, _ in reservations:
                counts[service] += 1
        for service, queue in self._dispatch_queues.items():
            for _, state, _, _ in queue:
                counts[service] += len(state.handlers) - state.next_handler
        return dict(counts)

    @property
    def dropped_diagnostics(self):
        """Number of offloaded log records or error callbacks discarded."""
        return self._diagnostics.dropped

    async def flush_diagnostics(self):
        """Wait for queued stream logs and error callbacks to finish."""
        worker = self._diagnostics.worker
        if worker is not None and not worker.done():
            await asyncio.shield(worker)

    def _release_handler_capacity(self, task):
        for _, slots in self._handler_capacity.pop(task, ()):
            slots.release()

    def _handler_task_done(self, task):
        self._handler_tasks.discard(task)
        self._release_handler_capacity(task)
        if task.cancelled():
            return
        exception = task.exception()
        if exception is not None:
            self._log_handler_exception(
                    'Asynchronous stream handler failed', exception)

    def _schedule_handler(self, service, result):
        sequential = service in self._sequential_handler_services
        if not sequential and self._handler_timeout is None:
            return asyncio.ensure_future(result)
        lock = (self._service_handler_locks.setdefault(service, asyncio.Lock())
                if sequential else None)
        started = False
        disposed = False

        def dispose_unstarted():
            nonlocal disposed
            if started or disposed:
                return
            disposed = True
            close = getattr(result, 'close', None)
            if close is not None:
                close()
            elif isinstance(result, asyncio.Future):
                result.cancel()

        async def run_in_order():
            nonlocal started
            try:
                async with asyncio.timeout(self._handler_timeout):
                    if lock is None:
                        started = True
                        await result
                    else:
                        async with lock:
                            started = True
                            await result
            finally:
                dispose_unstarted()

        task = asyncio.ensure_future(run_in_order())
        # A task cancelled before its first step never enters the finally block.
        def cleanup_unstarted(_):
            dispose_unstarted()
        task.add_done_callback(cleanup_unstarted)
        return task

    def _log_handler_exception(self, message, exception):
        self.logger.error(
                message,
                exc_info=(type(exception), exception,
                          exception.__traceback__))
        if self._on_handler_error is not None:
            if self._offload_sync_handlers:
                self._diagnostics.submit(self._report_error, exception)
            else:
                self._report_error(exception)

    def _report_error(self, exception):
        try:
            result = self._on_handler_error(exception)
            if inspect.isawaitable(result):
                close = getattr(result, 'close', None)
                if close is not None:
                    close()
                raise TypeError('on_handler_error must be synchronous')
        except Exception:
            get_logger().exception('Stream handler error callback failed')

    @staticmethod
    async def _run_offloaded(handler, message):
        result = await asyncio.to_thread(handler, message)
        if inspect.isawaitable(result):
            await result

    async def _drain_service(self, service, queue, generation):
        try:
            while queue and generation == self._connection_generation:
                message, state, label, size = queue[0]
                await self._dispatch_handlers(service, message, dispatch_state=state,
                                              label_message=label, defer=False)
                if generation != self._connection_generation:
                    return
                queue.popleft()
                self._deferred_count -= 1
                self._deferred_bytes -= size
        finally:
            if self._dispatch_queues.get(service) is queue:
                self._deferred_count -= len(queue)
                self._deferred_bytes -= sum(entry[3] for entry in queue)
                del self._dispatch_queues[service]

    async def _defer_dispatch(self, service, message, state, label):
        # One FIFO worker per saturated service. Keep its backlog bounded
        # independently of the socket's acknowledgement buffer.
        generation = self._connection_generation
        size = await _measure_message(message, self._max_pending_message_bytes)
        if generation != self._connection_generation:
            raise StreamClosedError('Stream connection replaced')
        if (self._deferred_count >= self._max_pending_messages or
                self._deferred_bytes + size > self._max_pending_message_bytes):
            raise StreamBufferOverflowError('Pending handler queue is full')
        snapshot = _PendingMessage({})
        snapshot.handlers = state.handlers
        snapshot.next_handler = state.next_handler
        start = service not in self._dispatch_queues
        queue = self._dispatch_queues.setdefault(service, deque())
        queue.append((message, snapshot, label, size))
        self._deferred_count += 1
        self._deferred_bytes += size
        if start:
            task = asyncio.create_task(self._drain_service(
                service, queue, self._connection_generation))
            self._dispatch_workers.add(task)
            task.add_done_callback(self._dispatch_worker_done)

    def _dispatch_worker_done(self, task):
        self._dispatch_workers.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self._log_handler_exception('Deferred stream dispatch failed', task.exception())

    async def _dispatch_handlers(self, service, message, *, dispatch_state,
                                 label_message=False, defer=True):
        generation = self._connection_generation
        if dispatch_state.handlers is None:
            dispatch_state.handlers = tuple(self._handlers.get(service, ()))
        handlers = dispatch_state.handlers
        slots = self._handler_slots
        if service in self._handler_limits:
            if service not in self._service_slots:
                self._service_slots[service] = asyncio.Semaphore(self._handler_limits[service])
            slots = self._service_slots[service]
        can_defer = defer and (service in self._sequential_handler_services
                               or service in self._handler_limits)
        if can_defer and handlers and (
                service in self._dispatch_queues or slots.locked()):
            await self._defer_dispatch(service, message, dispatch_state, label_message)
            return
        owns_message = False
        if label_message and handlers:
            try:
                labeled = await handlers[0].label_message_cooperatively(message)
                if generation != self._connection_generation:
                    raise StreamClosedError('Stream connection replaced')
                owns_message = labeled is not message
                message = labeled
            except StreamClosedError:
                raise
            except Exception as exception:
                self._log_handler_exception(
                        'Stream message relabeling failed', exception)
                return

        # Flat quote rows can be copied with dict.copy for each subscriber.
        # Check the shape once when multiple independent copies are needed.
        flat_content = (self._copy_messages and len(handlers) >= 3
                        and type(message) is dict and type(message.get('content')) is list
                        and all(k == 'content' or type(v) in _JSON_ATOMIC_TYPES
                                for k, v in message.items())
                        and all(type(row) is dict and
                                all(type(v) in _JSON_ATOMIC_TYPES for v in row.values())
                                for row in message['content']))
        for index in range(dispatch_state.next_handler, len(handlers)):
            handler = handlers[index]
            # An earlier handler for this same entry may have taken the
            # last slot. Queue only the uncalled handlers, retaining the
            # already labeled message and the current dispatch position.
            if can_defer and slots.locked():
                await self._defer_dispatch(service, message, dispatch_state, False)
                return
            # Apply backpressure before invoking a handler or creating a task.
            await slots.acquire()
            if generation != self._connection_generation:
                slots.release()
                raise StreamClosedError('Stream connection replaced')
            release_slot = True
            try:
                # Relabeling already copied data messages. Give that owned
                # copy to the last handler, after earlier handlers received
                # their independent copies. Keep the wire message untouched
                # so cancellation can safely resume a pending dispatch.
                use_owned_message = owns_message and index == len(handlers) - 1
                if use_owned_message or not self._copy_messages:
                    handler_message = message
                elif flat_content:
                    handler_message = message.copy()
                    handler_message['content'] = [row.copy() for row in message['content']]
                else:
                    handler_message = _copy_message(message)
                if self._offload_sync_handlers and not inspect.iscoroutinefunction(handler._func):
                    result = self._run_offloaded(handler, handler_message)
                else:
                    result = handler(handler_message)
                if inspect.isawaitable(result):
                    task = self._schedule_handler(service, result)
                    # Multiple invocations can return one in-flight Future.
                    # Observe completion once and release every acquired slot.
                    self._handler_capacity[task].append((service, slots))
                    if task not in self._handler_tasks:
                        self._handler_tasks.add(task)
                        task.add_done_callback(self._handler_task_done)
                    release_slot = False
            except Exception as exception:
                self._log_handler_exception(
                        'Synchronous stream handler failed', exception)
            finally:
                dispatch_state.next_handler += 1
                if release_slot:
                    slots.release()

    async def handle_message(self):
        # Serialize delivery and dispatch so a cancelled consumer can restore
        # its message before a later consumer starts dispatching newer data.
        generation = self._connection_generation
        async with self._dispatch_lock:
            if generation != self._connection_generation:
                raise StreamClosedError('Stream connection replaced')
            try:
                await self._handle_message()
            except StreamBufferOverflowError as exc:
                if generation == self._connection_generation and self._socket is not None:
                    self._overflow_error = str(exc)
                    await self._close_connection(exc)
                raise

    async def _wait_for_message(self, generation):
        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        self._message_waiters.append(waiter)
        self._ensure_reader(eager=not self._response_waiters)

        try:
            if waiter.done() and asyncio.current_task().cancelling():
                await asyncio.sleep(0)
            msg = await waiter
        except asyncio.CancelledError:
            # Cancellation can race with the reader delivering this waiter.
            # Put an already-delivered message back so the next consumer sees
            # it instead of silently losing it.
            if (generation == self._connection_generation
                    and waiter.done() and not waiter.cancelled()):
                try:
                    delivered_message = waiter.result()
                except BaseException:
                    pass
                else:
                    self._buffer_message(delivered_message, restore=True)
            try:
                self._message_waiters.remove(waiter)
            except ValueError:
                pass
            await self._stop_reader_if_idle()
            raise
        return msg

    async def _handle_message(self):
        # A reader may still be finishing handler cancellation after it has
        # closed the socket. Do not queue a waiter that it can no longer serve.
        if self._socket is None:
            self._raise_overflow()
            if self._connection_lost:
                raise StreamClosedError('Stream connection lost')
            raise ValueError('Socket not open. Did you forget to call login()?')
        generation = self._connection_generation
        if self._overflow_items:
            loop = asyncio.get_running_loop()
            if self._drain_count and (self._drain_count >= 16
                                      or loop.time() - self._drain_started >= 0.005):
                await asyncio.sleep(0)
                if generation != self._connection_generation:
                    raise StreamClosedError('Stream connection replaced')
                self._drain_count = 0
            if not self._drain_count:
                self._drain_started = loop.time()
            self._drain_count += 1
            msg = self._pop_buffered_message()
        else:
            self._drain_count = 0
            msg = await self._wait_for_message(generation)

        if isinstance(msg, UnparsableMessage):
            raise msg

        # response
        if 'response' in msg:
            raise UnexpectedResponse(msg,
                                     'unexpected response code during message handling: {}, msg is \'{}\''.format(
                                         msg['response'][0]['content']['code'],
                                         msg['response'][0]['content'].get('msg', '')))

        if not isinstance(msg, _PendingMessage):
            msg = _PendingMessage(msg)
        try:
            while msg.next_event < len(msg.events):
                if generation != self._connection_generation:
                    raise StreamClosedError('Stream connection replaced')
                entry, label_message = msg.events[msg.next_event]
                if not isinstance(entry, dict):
                    self.logger.warning('Ignoring non-object stream entry')
                elif not label_message and 'heartbeat' in entry:
                    pass
                elif isinstance(entry.get('service'), str):
                    await self._dispatch_handlers(
                        entry['service'], entry, dispatch_state=msg,
                        label_message=label_message)
                elif label_message:
                    # Data entries only: _receive() already logged notifications.
                    self.logger.warning(
                            'Ignoring stream entry without a valid service: '
                            '%s',
                            LazyLog(lambda entry=entry: redact_json(entry, stream=True)))
                msg.next_event += 1
                msg.next_handler = 0
                msg.handlers = None
                if msg.next_event % 128 == 0 and msg.next_event < len(msg.events):
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            # Capacity waits may interrupt a partly dispatched message. Resume
            # at the next uncalled handler instead of dropping it or repeating
            # handlers that already ran.
            if generation == self._connection_generation:
                self._buffer_message(msg, restore=True)
            await self._stop_reader_if_idle()
            raise

    ##########################################################################
    # LOGIN

    @staticmethod
    def _same_callback(first, second):
        if first is second:
            return True
        if type(first) is not type(second):
            return False
        # Repeated attribute access creates new bound method objects.
        # Avoid invoking arbitrary callable instances' value comparisons.
        if type(first) is MethodType:
            return (first.__self__ is second.__self__
                    and first.__func__ is second.__func__)
        if type(first) in (BuiltinMethodType, MethodWrapperType):
            return first.__self__ is second.__self__ and first == second
        return False

    def _add_handler(self, service, handler):
        if not any(self._same_callback(existing._func, handler._func)
                   for existing in self._handlers[service]):
            self._handlers[service].append(handler)

    def clear_handlers(self, service=None):
        """Remove registered handlers for a service, or all services if omitted.

        Use wire service names such as ``ACCT_ACTIVITY``. Already running
        handlers and dispatch snapshots are unaffected. Registrations otherwise
        survive logout and login.
        """
        if service is None:
            self._handlers.clear()
        else:
            self._handlers.pop(service, None)

    async def login(self, websocket_connect_args=None):
        '''
        Performs initial stream setup:
         * Fetches streaming information from the HTTP client's
           :meth:`~schwab.client.base.BaseClient.get_user_preferences` method
         * Initializes the socket
         * Builds and sends and authentication request
         * Waits for response indicating login success

        All stream operations are available after this method completes.

        :param websocket_connect_args: ``dict`` of additional arguments to pass
                                       to the websocket ``connect`` call. Useful 
                                       for setting timeouts and other connection 
                                       parameters. See `the official 
                                       documentation <https://websockets.readthedocs.io/en/stable/reference/client.html#websockets.client.connect>`__
                                       for details.
        '''

        loop = asyncio.get_running_loop()
        if self._event_loop is not None and self._event_loop is not loop:
            if ((self._reader_task is not None and not self._reader_task.done())
                    or any(not task.done() for task in self._handler_tasks)):
                raise RuntimeError('Close the stream on its original event loop '
                                   'before using it on another event loop')
            self._handler_slots = asyncio.Semaphore(self._max_pending_handler_tasks)
            self._send_lock = asyncio.Lock()
            self._login_lock = asyncio.Lock()
            self._dispatch_lock = asyncio.Lock()
            self._inline_reads = 0
            self._service_handler_locks.clear()
            self._service_slots.clear()
            self._subscription_locks.clear()
        self._event_loop = loop

        async with self._command_lock(self._login_lock, 'login lock'):
            await self._login(websocket_connect_args)

    async def _login(self, websocket_connect_args):
        # Fetch required data and initialize the client
        if isinstance(self._client, Client) and not self._offload_sync_preferences:
            warnings.warn(
                'Synchronous preference lookup blocks the event loop; use an '
                'async client or offload_sync_preferences=True when safe.',
                RuntimeWarning, stacklevel=2)
        if self._offload_sync_preferences:
            r = await asyncio.to_thread(self._client.get_user_preferences)
        else:
            r = self._client.get_user_preferences()

        # We don't actually know whether the client is synchronous or
        # asynchronous, so work around by awaiting the response if necessary
        if inspect.isawaitable(r):
            r = await r
        if r.status_code != httpx.codes.OK:
            r.raise_for_status()
            # Other 2xx codes (such as 204) carry no preferences to parse.
            raise httpx.HTTPStatusError(
                'Unexpected status code {} fetching user preferences'.format(
                    r.status_code),
                request=getattr(r, '_request', None), response=r)
        r = r.json()

        await self._init_from_preferences(
                r, websocket_connect_args if websocket_connect_args else {})

        generation = self._connection_generation
        try:
            # Build and send the request object
            request_parameters = {
                'Authorization': self._client.token_metadata.token['access_token'],
                'SchwabClientChannel': self._stream_channel,
                'SchwabClientFunctionId': self._stream_function_id,
            }
            request, request_id = self._make_request(
                service='ADMIN', command='LOGIN',
                parameters=request_parameters)
            await self._send_request_and_await_response(
                    request, request_id, 'ADMIN', 'LOGIN')
        except BaseException:
            try:
                if generation == self._connection_generation:
                    await self._close_connection()
            except Exception:
                self.logger.exception('Failed to close stream after login failure')
            raise

    ##########################################################################
    # LOGOUT

    async def logout(self):
        '''
        Performs a logout operation on the stream. After this method is called,
        no further stream operations are possible. The client must be
        re-initialized with :meth:`login` to perform further operations.
        '''
        generation = self._connection_generation
        request, request_id = self._make_request(
            service='ADMIN', command='LOGOUT',
            parameters={})
        try:
            await self._send_request_and_await_response(
                    request, request_id, 'ADMIN', 'LOGOUT')
        finally:
            if generation == self._connection_generation:
                await self._close_connection()

    ##########################################################################
    # ADMIN notifications

    def add_admin_handler(self, handler):
        '''
        Adds a handler for ``ADMIN`` notifications, such as a notice that
        Schwab has stopped streaming. Handlers receive each notification entry
        as Schwab sent it, without field relabeling. Notifications are also
        logged at ``WARNING`` when received. See :ref:`stream_notifications`.
        '''
        self._add_handler('ADMIN', _UnlabeledHandler(handler))

    ##########################################################################
    # ACCT_ACTIVITY

    class AccountActivityFields(_BaseFieldEnum):
        '''
        Data fields for equity account activity. Primarily an implementation detail
        and not used in client code. Provided here as documentation for key
        values stored returned in the stream messages.
        '''

        #: Passed back to the client from the request to identify a subscription this response belongs to.
        SUBSCRIPTION_KEY = 0

        #: Account Number that the activity occurred on.
        ACCOUNT = 1

        #: Message Type that dictates the format of the Message Data field.
        MESSAGE_TYPE = 2

        #: The core data for the message. Either JSON-formatted data describing the update, NULL in some cases,
        #: or plain text in case of ERROR.
        MESSAGE_DATA = 3

    async def account_activity_sub(self):
        '''
        Subscribe to account activity associated with this streaming
        connection. See :class:`AccountActivityFields` for more info.
        '''
        await self._service_op(
            [self._stream_correl_id], 'ACCT_ACTIVITY', 'SUBS',
            self.AccountActivityFields)

    async def account_activity_unsubs(self):
        '''
        Un-Subscribe from account activity associated with this streaming
        connection. See :class:`AccountActivityFields` for more info.
        '''
        await self._service_op([self._stream_correl_id], 'ACCT_ACTIVITY', 'UNSUBS')

    def add_account_activity_handler(self, handler):
        '''
        Adds a handler to the account activity subscription. See
        :ref:`registering_handlers` for details.
        '''
        self._add_handler('ACCT_ACTIVITY', _Handler(handler,
                                                        self.AccountActivityFields))

    ##########################################################################
    # CHART_EQUITY

    class ChartEquityFields(_BaseFieldEnum):
        '''
        Data fields for equity OHLCV data. Primarily an implementation detail
        and not used in client code. Provided here as documentation for key
        values stored returned in the stream messages.
        '''

        #: Ticker symbol
        SYMBOL = 0

        #: Opening price for the minute
        OPEN_PRICE = 1

        #: Highest price for the minute
        HIGH_PRICE = 2

        #: Lowest price for the minute
        LOW_PRICE = 3

        #: Closing price for the minute
        CLOSE_PRICE = 4

        #: Total volume for the minute
        VOLUME = 5

        #: Sequence identifying the candle minute
        SEQUENCE = 6

        #: Chart timestamp
        CHART_TIME_MILLIS = 7

        #: Chart day
        CHART_DAY = 8

    async def chart_equity_subs(self, symbols):
        '''
        Subscribe to equity charts. Behavior is undefined if called multiple
        times.

        :param symbols: Equity symbols to subscribe to.'''
        await self._service_op(
            symbols, 'CHART_EQUITY', 'SUBS', self.ChartEquityFields,
            fields=self.ChartEquityFields.all_fields())

    async def chart_equity_unsubs(self, symbols):
        '''
        Un-Subscribe to equity charts. Behavior is undefined if called multiple
        times.

        :param symbols: Equity symbols to subscribe to.'''
        await self._service_op(symbols, 'CHART_EQUITY', 'UNSUBS')

    async def chart_equity_add(self, symbols):
        '''
        Add a symbol to the equity charts subscription. Behavior is undefined
        if called before :meth:`chart_equity_subs`.

        :param symbols: Equity symbols to add to the subscription.
        '''
        await self._service_op(
            symbols, 'CHART_EQUITY', 'ADD', self.ChartEquityFields,
            fields=self.ChartEquityFields.all_fields())

    def add_chart_equity_handler(self, handler):
        '''
        Adds a handler to the equity chart subscription. See
        :ref:`registering_handlers` for details.
        '''
        self._add_handler('CHART_EQUITY', _Handler(handler,
                                                       self.ChartEquityFields))

    ##########################################################################
    # CHART_FUTURES

    class ChartFuturesFields(_BaseFieldEnum):
        '''
        Data fields for equity OHLCV data. Primarily an implementation detail
        and not used in client code. Provided here as documentation for key
        values stored returned in the stream messages.
        '''

        #: Ticker symbol in upper case.
        SYMBOL = 0

        #: Milliseconds since Epoch
        CHART_TIME_MILLIS = 1

        #: Opening price for the minute
        OPEN_PRICE = 2

        #: Highest price for the minute
        HIGH_PRICE = 3

        #: Chart's lowest price for the minute
        LOW_PRICE = 4

        #: Closing price for the minute
        CLOSE_PRICE = 5

        #: Total volume for the minute
        VOLUME = 6

    async def chart_futures_subs(self, symbols):
        '''
        Subscribe to futures charts. Behavior is undefined if called multiple
        times.

        :param symbols: Futures symbols to subscribe to.
        '''
        await self._service_op(
            symbols, 'CHART_FUTURES', 'SUBS', self.ChartFuturesFields,
            fields=self.ChartFuturesFields.all_fields())

    async def chart_futures_unsubs(self, symbols):
        '''
        Un-Subscribe to futures charts. Behavior is undefined if called multiple
        times.

        :param symbols: Futures symbols to subscribe to.
        '''
        await self._service_op(symbols, 'CHART_FUTURES', 'UNSUBS')

    async def chart_futures_add(self, symbols):
        '''
        Add a symbol to the futures chart subscription. Behavior is undefined
        if called before :meth:`chart_futures_subs`.

        :param symbols: Futures symbols to add to the subscription.
        '''
        await self._service_op(
            symbols, 'CHART_FUTURES', 'ADD', self.ChartFuturesFields,
            fields=self.ChartFuturesFields.all_fields())

    def add_chart_futures_handler(self, handler):
        '''
        Adds a handler to the futures chart subscription. See
        :ref:`registering_handlers` for details.
        '''
        self._add_handler('CHART_FUTURES', _Handler(handler,
                                                        self.ChartFuturesFields))

    ##########################################################################
    # LEVELONE_EQUITIES

    class LevelOneEquityFields(_BaseFieldEnum):
        '''
        Fields for equity quotes.
        '''

        #: Ticker symbol
        SYMBOL = 0

        #: Bid price
        BID_PRICE = 1

        #: Ask price
        ASK_PRICE = 2

        #: Last trade price
        LAST_PRICE = 3

        #: Size of the highest bid
        BID_SIZE = 4

        #: Size of the lowest ask
        ASK_SIZE = 5

        #: Exchange ID of the lowest ask
        ASK_ID = 6

        #: Exchange ID of the highest bid
        BID_ID = 7

        #: Total volume trade to date
        TOTAL_VOLUME = 8

        #: Size of the last trade
        LAST_SIZE = 9

        #: Daily high price
        HIGH_PRICE = 10

        #: Daily low price
        LOW_PRICE = 11

        #: Previous close price
        CLOSE_PRICE = 12

        #: Exchange ID
        EXCHANGE_ID = 13

        #: Is this equity marginable?
        MARGINABLE = 14

        #: Description
        DESCRIPTION = 15

        #: Exchange ID of the last trade
        LAST_ID = 16

        #: Today's open price
        OPEN_PRICE = 17

        #: Net change
        NET_CHANGE = 18

        #: 52 week high price
        HIGH_PRICE_52_WEEK = 19

        #: 52 week low price
        LOW_PRICE_52_WEEK = 20

        #: P/E ratio
        PE_RATIO = 21

        #: Dividend amount
        DIVIDEND_AMOUNT = 22

        #: Dividend yield
        DIVIDEND_YIELD = 23

        #: ETF net asset value
        NAV = 24

        #: Exchange name
        EXCHANGE_NAME = 25

        #: Dividend date
        DIVIDEND_DATE = 26

        #: Is this a regular market quote?
        REGULAR_MARKET_QUOTE = 27

        #: Is this a regular market trade?
        REGULAR_MARKET_TRADE = 28

        #: Regular market last price
        REGULAR_MARKET_LAST_PRICE = 29

        #: Regular market last size
        REGULAR_MARKET_LAST_SIZE = 30

        #: Regular market net change
        REGULAR_MARKET_NET_CHANGE = 31

        #: Security status
        SECURITY_STATUS = 32

        #: Mark
        MARK = 33

        #: Quote time in milliseconds
        QUOTE_TIME_MILLIS = 34

        #: Last trade time in milliseconds
        TRADE_TIME_MILLIS = 35

        #: Regular market trade time in milliseconds
        REGULAR_MARKET_TRADE_MILLIS = 36

        #: Bid time in millis
        BID_TIME_MILLIS = 37

        #: Ask time in millis
        ASK_TIME_MILLIS = 38

        #: Ask MIC ID
        ASK_MIC_ID = 39

        #: Bid MIC ID
        BID_MIC_ID = 40

        #: Last trade MIC ID
        LAST_MIC_ID = 41

        #: Net change in percent
        NET_CHANGE_PERCENT = 42

        #: Regular market change in percent
        REGULAR_MARKET_CHANGE_PERCENT = 43

        #: Mark change
        MARK_CHANGE = 44

        #: Mark change in percent
        MARK_CHANGE_PERCENT = 45

        #: HTB quantity
        HTB_QUANTITY = 46

        #: HTB rate
        HTB_RATE = 47

        #: Is this equity hard to borrow?
        HARD_TO_BORROW = 48

        #: Is this equity shortable
        IS_SHORTABLE = 49

        #: Post market net change
        POST_MARKET_NET_CHANGE = 50

        #: Post market net change percent
        POST_MARKET_NET_CHANGE_PERCENT = 51

    async def level_one_equity_subs(self, symbols, *, fields=None):
        '''
        Subscribe to level one equity quote data.

        :param symbols: Equity symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneEquityFields` representing
                       the fields to return in streaming entries. If unset, all
                       fields will be requested.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneEquityFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_EQUITIES', 'SUBS', self.LevelOneEquityFields,
            fields=fields)

    async def level_one_equity_unsubs(self, symbols):
        '''
        Un-Subscribe to level one equity quote data.

        :param symbols: Equity symbols to receive quotes for
        '''

        await self._service_op(symbols, 'LEVELONE_EQUITIES', 'UNSUBS')

    async def level_one_equity_add(self, symbols, *, fields=None):
        '''
        Add symbols to the list to receive quotes for.

        :param symbols: Equity symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneEquityFields` representing
                       the fields to return. If unset, reuse the last
                       acknowledged SUBS or VIEW fields, or request all fields
                       if there is no prior SUBS or VIEW.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneEquityFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_EQUITIES', 'ADD',
            self.LevelOneEquityFields, fields=fields)

    def add_level_one_equity_handler(self, handler):
        '''
        Register a function to handle level one equity quotes as they are sent.
        See :ref:`registering_handlers` for details.
        '''
        self._add_handler('LEVELONE_EQUITIES',
                _Handler(handler, self.LevelOneEquityFields))

    ##########################################################################
    # LEVELONE_OPTIONS

    class LevelOneOptionFields(_BaseFieldEnum):
        '''
        '''

        #: Option symbol
        SYMBOL = 0

        #: Description
        DESCRIPTION = 1

        #: Highest bid price
        BID_PRICE = 2

        #: Lowest ask price
        ASK_PRICE = 3

        #: Last trade price
        LAST_PRICE = 4

        #: Today's high price
        HIGH_PRICE = 5

        #: Today's low price
        LOW_PRICE = 6

        #: Last close price
        CLOSE_PRICE = 7

        #: Today's total volume
        TOTAL_VOLUME = 8

        #: Open interest
        OPEN_INTEREST = 9

        #: Volatility
        VOLATILITY = 10

        #: Money intrinsic value
        MONEY_INTRINSIC_VALUE = 11

        #: Expiration year
        EXPIRATION_YEAR = 12

        #: Multiplier
        MULTIPLIER = 13

        #: Digits
        DIGITS = 14

        #: Open price
        OPEN_PRICE = 15

        #: Highest bid size
        BID_SIZE = 16

        #: Lowest ask size
        ASK_SIZE = 17

        #: Last trade size
        LAST_SIZE = 18

        #: Net change
        NET_CHANGE = 19

        #: Contract strike price
        STRIKE_PRICE = 20

        #: Deprecated alias for :attr:`STRIKE_PRICE`
        STRIKE_TYPE = 20

        #: Contract type
        CONTRACT_TYPE = 21

        #: Underlying symbol
        UNDERLYING = 22

        #: Expiration month
        EXPIRATION_MONTH = 23

        #: Deliverables
        DELIVERABLES = 24

        #: Time value
        TIME_VALUE = 25

        #: Expiration day
        EXPIRATION_DAY = 26

        #: Days to expiration
        DAYS_TO_EXPIRATION = 27

        #: Delta
        DELTA = 28

        #: Gamma
        GAMMA = 29

        #: Theta
        THETA = 30

        #: Vega
        VEGA = 31

        #: Rho
        RHO = 32

        #: Security status
        SECURITY_STATUS = 33

        #: Theoretical option value
        THEORETICAL_OPTION_VALUE = 34

        #: Underlying price
        UNDERLYING_PRICE = 35

        #: UV expiration type
        UV_EXPIRATION_TYPE = 36

        #: Mark
        MARK = 37

        #: Quote time in millis
        QUOTE_TIME_MILLIS = 38

        #: Last trade time in millis
        TRADE_TIME_MILLIS = 39

        #: Exchange ID
        EXCHANGE_ID = 40

        #: Exchange name
        EXCHANGE_NAME = 41

        #: Last trading day
        LAST_TRADING_DAY = 42

        #: Settlement type
        SETTLEMENT_TYPE = 43

        #: Net percent change
        NET_PERCENT_CHANGE = 44

        #: Mark change
        MARK_CHANGE = 45

        #: Mark change in percent
        MARK_CHANGE_PERCENT = 46

        #: Implied yield
        IMPLIED_YIELD = 47

        #: Is penny stock?
        IS_PENNY = 48

        #: Option root
        OPTION_ROOT = 49

        #: 52 week high price
        HIGH_PRICE_52_WEEK = 50

        #: 52 week low price
        LOW_PRICE_52_WEEK = 51

        #: Indicative asking price
        INDICATIVE_ASKING_PRICE = 52

        #: Indicative bid price
        INDICATIVE_BID_PRICE = 53

        #: Indicative quote time
        INDICATIVE_QUOTE_TIME = 54

        #: Exercise type
        EXERCISE_TYPE = 55

    async def level_one_option_subs(self, symbols, *, fields=None):
        '''
        Subscribe to level one option quote data.

        :param symbols: Option symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneOptionFields` representing
                       the fields to return in streaming entries. If unset, all
                       fields will be requested.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneOptionFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_OPTIONS', 'SUBS', self.LevelOneOptionFields,
            fields=fields)

    async def level_one_option_unsubs(self, symbols):
        '''
        Un-Subscribe to level one option quote data.

        :param symbols: Option symbols to receive quotes for
        '''
        await self._service_op(symbols, 'LEVELONE_OPTIONS', 'UNSUBS')

    async def level_one_option_add(self, symbols, *, fields=None):
        '''
        Add symbols to the list to receive quotes for.

        :param symbols: Option symbols to add to list to receive quotes for
        :param fields: Iterable of :class:`LevelOneOptionFields` representing
                       the fields to return. If unset, reuse the last
                       acknowledged SUBS or VIEW fields, or request all fields
                       if there is no prior SUBS or VIEW.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneOptionFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_OPTIONS', 'ADD',
            self.LevelOneOptionFields, fields=fields)

    def add_level_one_option_handler(self, handler):
        '''
        Register a function to handle level one options quotes as they are sent.
        See :ref:`registering_handlers` for details.
        '''
        self._add_handler('LEVELONE_OPTIONS',
                _Handler(handler, self.LevelOneOptionFields))

    ##########################################################################
    # LEVELONE_FUTURES

    class LevelOneFuturesFields(_BaseFieldEnum):
        '''
        '''

        #: Ticker symbol in upper case.
        SYMBOL = 0

        #: Current Best Bid Price
        BID_PRICE = 1

        #: Current Best Ask Price
        ASK_PRICE = 2

        #: Price at which the last trade was matched
        LAST_PRICE = 3

        #: Number of contracts for bid
        BID_SIZE = 4

        #: Number of contracts for ask
        ASK_SIZE = 5

        #: Exchange with the best bid
        BID_ID = 6

        #: Exchange with the best ask
        ASK_ID = 7

        #: Aggregated contracts traded throughout the day, including pre/post market hours.
        TOTAL_VOLUME = 8

        #: Number of contracts traded with last trade
        LAST_SIZE = 9

        #: Time of the last quote in milliseconds since epoch
        QUOTE_TIME_MILLIS = 10

        #: Time of the last trade in milliseconds since epoch
        TRADE_TIME_MILLIS = 11

        #: Day's high trade price
        HIGH_PRICE = 12

        #: Day's low trade price
        LOW_PRICE = 13

        #: Previous day's closing price
        CLOSE_PRICE = 14

        #: Primary "listing" Exchange
        EXCHANGE_ID = 15

        #: Description of the product
        DESCRIPTION = 16

        #: Exchange where last trade was executed
        LAST_ID = 17

        #: Day's Open Price
        OPEN_PRICE = 18

        #: Current Last-Prev Close
        NET_CHANGE = 19

        #: Current percent change
        FUTURE_CHANGE_PERCENT = 20

        #: Name of exchange
        EXCHANGE_NAME = 21

        #: Trading status of the symbol
        SECURITY_STATUS = 22

        #: The total number of futures contracts that are not closed or delivered on a particular day
        OPEN_INTEREST = 23

        #: Mark-to-Market value is calculated daily using current prices to determine profit/loss
        MARK = 24

        #: Minimum price movement
        TICK = 25

        #: Minimum amount that the price of the market can change
        TICK_AMOUNT = 26

        #: Futures product
        PRODUCT = 27

        #: Display in fraction or decimal format.
        FUTURE_PRICE_FORMAT = 28

        #: Trading hours
        FUTURE_TRADING_HOURS = 29

        #: Flag to indicate if this future contract is tradable
        FUTURE_IS_TRADABLE = 30

        #: Point value
        FUTURE_MULTIPLIER = 31

        #: Indicates if this contract is active
        FUTURE_IS_ACTIVE = 32

        #: Closing price
        FUTURE_SETTLEMENT_PRICE = 33

        #: Symbol of the active contract
        FUTURE_ACTIVE_SYMBOL = 34

        #: Expiration date of this contract
        FUTURE_EXPIRATION_DATE = 35

        #: Expiration Style
        EXPIRATION_STYLE = 36

        #: Time of the last ask-side quote in milliseconds since epoch
        ASK_TIME_MILLIS = 37

        #: Time of the last bid-side quote in milliseconds since epoch
        BID_TIME_MILLIS = 38

        #: Indicates if this contract has quoted during the active session
        QUOTED_IN_SESSION = 39

        #: Expiration date of this contract
        SETTLEMENT_DATE = 40

    async def level_one_futures_subs(self, symbols, *, fields=None):
        '''
        Subscribe to level one futures quote data.

        :param symbols: Futures symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneFuturesFields` representing
                       the fields to return in streaming entries. If unset, all
                       fields will be requested.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneFuturesFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FUTURES', 'SUBS', self.LevelOneFuturesFields,
            fields=fields)

    async def level_one_futures_unsubs(self, symbols):
        '''
        Un-Subscribe to level one futures quote data.

        :param symbols: Futures symbols to receive quotes for
        '''

        await self._service_op(symbols, 'LEVELONE_FUTURES', 'UNSUBS')

    async def level_one_futures_add(self, symbols, *, fields=None):
        '''
        Add symbols to the list to receive quotes for.

        :param symbols: Futures symbols to add to the list to receive quotes for
        :param fields: Iterable of :class:`LevelOneFuturesFields` representing
                       the fields to return. If unset, reuse the last
                       acknowledged SUBS or VIEW fields, or request all fields
                       if there is no prior SUBS or VIEW.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneFuturesFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FUTURES', 'ADD',
            self.LevelOneFuturesFields, fields=fields)

    def add_level_one_futures_handler(self, handler):
        '''
        Register a function to handle level one futures quotes as they are sent.
        See :ref:`registering_handlers` for details.
        '''
        self._add_handler('LEVELONE_FUTURES',
            _Handler(handler, self.LevelOneFuturesFields))

    ##########################################################################
    # LEVELONE_FOREX

    class LevelOneForexFields(_BaseFieldEnum):
        '''
        '''

        #: Ticker symbol in upper case.
        SYMBOL = 0

        #: Current Bid Price
        BID_PRICE = 1

        #: Current Ask Price
        ASK_PRICE = 2

        #: Price at which the last trade was matched
        LAST_PRICE = 3

        #: Number of currency pairs for bid
        BID_SIZE = 4

        #: Number of currency pairs for ask
        ASK_SIZE = 5

        #: Aggregated currency pairs traded throughout the day, including pre/post market hours.
        TOTAL_VOLUME = 6

        #: Number of currency pairs traded with last trade
        LAST_SIZE = 7

        #: Trade time of the last quote in milliseconds since epoch
        QUOTE_TIME_MILLIS = 8

        #: Trade time of the last trade in milliseconds since epoch
        TRADE_TIME_MILLIS = 9

        #: Day's high trade price
        HIGH_PRICE = 10

        #: Day's low trade price
        LOW_PRICE = 11

        #: Previous day's closing price
        CLOSE_PRICE = 12

        #: Exchange Id
        EXCHANGE_ID = 13

        #: Description of the product
        DESCRIPTION = 14

        #: Day's Open Price
        OPEN_PRICE = 15

        #: Current Last-Prev Close
        NET_CHANGE = 16

        #: Current percent change
        CHANGE_PERCENT = 17

        #: Name of exchange
        EXCHANGE_NAME = 18

        #: Valid decimal points
        DIGITS = 19

        #: Trading status of the symbol
        SECURITY_STATUS = 20

        #: Minimum price movement
        TICK = 21

        #: Minimum amount that the price of the market can change
        TICK_AMOUNT = 22

        #: Product name
        PRODUCT = 23

        #: Trading hours
        TRADING_HOURS = 24

        #: Flag to indicate if this forex is tradable
        IS_TRADABLE = 25

        #: Market Maker
        MARKET_MAKER = 26

        #: Highest price traded in the past 12 months, or 52 weeks
        HIGH_PRICE_52_WEEK = 27

        #: Lowest price traded in the past 12 months, or 52 weeks
        LOW_PRICE_52_WEEK = 28

        #: Mark-to-Market value is calculated daily using current prices to determine profit/loss
        MARK = 29

    async def level_one_forex_subs(self, symbols, *, fields=None):
        '''
        Subscribe to level one forex quote data.

        :param symbols: Forex symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneForexFields` representing
                       the fields to return in streaming entries. If unset, all
                       fields will be requested.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneForexFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FOREX', 'SUBS', self.LevelOneForexFields,
            fields=fields)

    async def level_one_forex_unsubs(self, symbols):
        '''
        Un-Subscribe to level one forex quote data.

        :param symbols: Forex symbols to receive quotes for
        '''

        await self._service_op(symbols, 'LEVELONE_FOREX', 'UNSUBS')

    async def level_one_forex_add(self, symbols, *, fields=None):
        '''
        Add symbols to the list to receive quotes for.

        :param symbols: Forex symbols to add to list to receive quotes for
        :param fields: Iterable of :class:`LevelOneForexFields` representing
                       the fields to return. If unset, reuse the last
                       acknowledged SUBS or VIEW fields, or request all fields
                       if there is no prior SUBS or VIEW.

        '''
        fields = self._with_required_field(
                fields, self.LevelOneForexFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FOREX', 'ADD',
            self.LevelOneForexFields, fields=fields)

    def add_level_one_forex_handler(self, handler):
        '''
        Register a function to handle level one forex quotes as they are sent.
        See :ref:`registering_handlers` for details.
        '''
        self._add_handler('LEVELONE_FOREX', _Handler(handler,
                                                         self.LevelOneForexFields))

    ##########################################################################
    # LEVELONE_FUTURES_OPTIONS

    class LevelOneFuturesOptionsFields(_BaseFieldEnum):
        '''
        '''

        #: Ticker symbol in upper case.
        SYMBOL = 0

        #: Current Bid Price
        BID_PRICE = 1

        #: Current Ask Price
        ASK_PRICE = 2

        #: Price at which the last trade was matched
        LAST_PRICE = 3

        #: Number of contracts for bid
        BID_SIZE = 4

        #: Number of contracts for ask
        ASK_SIZE = 5

        #: Exchange with the bid
        BID_ID = 6

        #: Exchange with the ask
        ASK_ID = 7

        #: Aggregated contracts traded throughout the day, including pre/post market hours.
        TOTAL_VOLUME = 8

        #: Number of contracts traded with last trade
        LAST_SIZE = 9

        #: Trade time of the last quote in milliseconds since epoch
        QUOTE_TIME_MILLIS = 10

        #: Trade time of the last trade in milliseconds since epoch
        TRADE_TIME_MILLIS = 11

        #: Day's high trade price
        HIGH_PRICE = 12

        #: Day's low trade price
        LOW_PRICE = 13

        #: Previous day's closing price
        CLOSE_PRICE = 14

        #: Exchange where last trade was executed
        LAST_ID = 15

        #: Description of the product
        DESCRIPTION = 16

        #: Day's Open Price
        OPEN_PRICE = 17

        #: Open Interest
        OPEN_INTEREST = 18

        #: Mark-to-Market value is calculated daily using current prices to determine profit/loss
        MARK = 19

        #: Minimum price movement
        TICK = 20

        #: Minimum amount that the price of the market can change
        TICK_AMOUNT = 21

        #: Point value
        FUTURE_MULTIPLIER = 22

        #: Closing price
        FUTURE_SETTLEMENT_PRICE = 23

        #: Underlying symbol
        UNDERLYING_SYMBOL = 24

        #: Strike Price
        STRIKE_PRICE = 25

        #: Expiration date of this contract
        FUTURE_EXPIRATION_DATE = 26

        #: Expiration Style
        EXPIRATION_STYLE = 27

        #: Contract Type
        CONTRACT_TYPE = 28

        #: Security Status
        SECURITY_STATUS = 29

        #: Exchange character
        EXCHANGE_ID = 30

        #: Display name of exchange
        EXCHANGE_NAME = 31

    async def level_one_futures_options_subs(self, symbols, *, fields=None):
        '''
        Subscribe to level one futures options quote data.

        :param symbols: Futures options symbols to receive quotes for
        :param fields: Iterable of :class:`LevelOneFuturesOptionsFields`
                       representing the fields to return in streaming entries.
                       If unset, all fields will be requested.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneFuturesOptionsFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FUTURES_OPTIONS', 'SUBS',
            self.LevelOneFuturesOptionsFields, fields=fields)

    async def level_one_futures_options_unsubs(self, symbols):
        '''
        Un-Subscribe to level one futures options quote data.

        :param symbols: Futures options symbols to receive quotes for
        '''

        await self._service_op(symbols, 'LEVELONE_FUTURES_OPTIONS', 'UNSUBS')

    async def level_one_futures_options_add(self, symbols, *, fields=None):
        '''
        Add symbols to the list to receive quotes for.

        :param symbols: Futures options symbols add to list to receive quotes for
        :param fields: Iterable of :class:`LevelOneFuturesOptionsFields`
                       representing the fields to return in streaming entries.
                       If unset, reuse the last acknowledged SUBS or VIEW fields,
                       or request all fields if there is no prior SUBS or VIEW.
        '''
        fields = self._with_required_field(
                fields, self.LevelOneFuturesOptionsFields.SYMBOL)
        await self._service_op(
            symbols, 'LEVELONE_FUTURES_OPTIONS', 'ADD',
            self.LevelOneFuturesOptionsFields, fields=fields)

    def add_level_one_futures_options_handler(self, handler):
        '''
        Register a function to handle level one futures options quotes as they
        are sent. See :ref:`registering_handlers` for details.
        '''
        self._add_handler('LEVELONE_FUTURES_OPTIONS',
            _Handler(handler, self.LevelOneFuturesOptionsFields))

    ##########################################################################
    # Common book utilities

    class BookFields(_BaseFieldEnum):
        SYMBOL = 0
        BOOK_TIME = 1
        BIDS = 2
        ASKS = 3

    class BidFields(_BaseFieldEnum):
        BID_PRICE = 0
        TOTAL_VOLUME = 1
        NUM_BIDS = 2
        BIDS = 3

    class PerExchangeBidFields(_BaseFieldEnum):
        EXCHANGE = 0
        BID_VOLUME = 1
        QUOTE_TIME_MILLIS = 2
        #: Backward-compatible enum alias; handler output uses QUOTE_TIME_MILLIS.
        SEQUENCE = 2

    class AskFields(_BaseFieldEnum):
        ASK_PRICE = 0
        TOTAL_VOLUME = 1
        NUM_ASKS = 2
        ASKS = 3

    class PerExchangeAskFields(_BaseFieldEnum):
        EXCHANGE = 0
        ASK_VOLUME = 1
        QUOTE_TIME_MILLIS = 2
        #: Backward-compatible enum alias; handler output uses QUOTE_TIME_MILLIS.
        SEQUENCE = 2

    class _BookHandler(_Handler):
        async def label_message_cooperatively(self, msg):
            if type(msg) is not dict or type(msg.get('content')) is not list:
                return self.label_message(msg)

            # Build a private tree directly in its final form. Each list is
            # filled before dispatch, including both sides and their exchanges.
            child_fields = {
                StreamClient.BookFields: {'BIDS': StreamClient.BidFields,
                                          'ASKS': StreamClient.AskFields},
                StreamClient.BidFields: {'BIDS': StreamClient.PerExchangeBidFields},
                StreamClient.AskFields: {'ASKS': StreamClient.PerExchangeAskFields},
            }
            pending = []
            def copy_nested(key, value):
                child = children.get(key)
                if child is None or not isinstance(value, list):
                    return _json_clone(value)
                result = []
                pending.append((value, result, child))
                return result

            try:
                result = {k: [] if k == 'content' else _json_clone(v)
                          for k, v in msg.items()}
                pending.append((msg['content'], result['content'], self._field_enum_type))
                processed = 0
                while pending:
                    entries, output, fields = pending.pop()
                    if type(entries) is not list:
                        return self.label_message(msg)
                    children = child_fields.get(fields)
                    copy_entry = fields.relabeled_copy
                    mapping = fields.key_mapping()
                    for entry in entries:
                        if type(entry) is dict:
                            output.append(copy_entry(entry, copy_nested if children else None,
                                                     key_mapping=mapping))
                        elif isinstance(entry, dict):
                            return self.label_message(msg)
                        else:
                            output.append(_json_clone(entry))
                        processed += 1
                        if processed % 128 == 0:
                            await asyncio.sleep(0)
                return result
            except RecursionError:
                return self.label_message(msg)

        def label_message(self, msg):
            # Relabel top-level fields. The result is a fresh copy whenever
            # there is content to relabel, so nested levels can be relabeled
            # in place below.
            new_msg = super().label_message(msg)
            content = new_msg.get('content') if isinstance(new_msg, dict) else None
            if not isinstance(content, list):
                return new_msg

            # Relabel the price levels and their per-exchange entries that
            # are present. Partial levels are kept rather than dropping the
            # whole message.
            sides = (
                ('BIDS', StreamClient.BidFields,
                 StreamClient.PerExchangeBidFields),
                ('ASKS', StreamClient.AskFields,
                 StreamClient.PerExchangeAskFields),
            )
            for entry in content:
                if not isinstance(entry, dict):
                    continue
                for side, level_fields, exchange_fields in sides:
                    levels = entry.get(side)
                    if not isinstance(levels, list):
                        continue
                    for level in levels:
                        if not isinstance(level, dict):
                            continue
                        level_fields.relabel_message(level, level)
                        exchanges = level.get(side)
                        if not isinstance(exchanges, list):
                            continue
                        for exchange in exchanges:
                            if isinstance(exchange, dict):
                                exchange_fields.relabel_message(
                                    exchange, exchange)

            return new_msg

    ##########################################################################
    # NYSE_BOOK

    async def nyse_book_subs(self, symbols):
        '''
        Subscribe to the NYSE level two order book.

        :param symbols: NYSE symbols to subscribe to.
        '''
        await self._service_op(
            symbols, 'NYSE_BOOK', 'SUBS',
            self.BookFields, fields=self.BookFields.all_fields())

    async def nyse_book_unsubs(self, symbols):
        '''
        Un-Subscribe to the NYSE level two order book.

        :param symbols: NYSE symbols to unsubscribe from.
        '''
        await self._service_op(symbols, 'NYSE_BOOK', 'UNSUBS')

    async def nyse_book_add(self, symbols):
        '''
        Add to the NYSE level two order book.

        :param symbols: NYSE symbols to add to the subscription.
        '''
        await self._service_op(symbols, 'NYSE_BOOK', 'ADD', self.BookFields)

    def add_nyse_book_handler(self, handler):
        '''
        Register a function to handle level two NYSE book data as it is updated
        See :ref:`registering_handlers` for details.
        '''
        self._add_handler('NYSE_BOOK',
            self._BookHandler(handler, self.BookFields))

    ##########################################################################
    # NASDAQ_BOOK

    async def nasdaq_book_subs(self, symbols):
        '''
        Subscribe to the NASDAQ level two order book.

        :param symbols: NASDAQ symbols to subscribe to.
        '''
        await self._service_op(symbols, 'NASDAQ_BOOK', 'SUBS',
                               self.BookFields,
                               fields=self.BookFields.all_fields())

    async def nasdaq_book_unsubs(self, symbols):
        '''
        Un-Subscribe to the NASDAQ level two order book.

        :param symbols: NASDAQ symbols to unsubscribe from.
        '''
        await self._service_op(symbols, 'NASDAQ_BOOK', 'UNSUBS')

    async def nasdaq_book_add(self, symbols):
        '''
        Add to the NASDAQ level two order book.

        :param symbols: NASDAQ symbols to add to the subscription.
        '''
        await self._service_op(symbols, 'NASDAQ_BOOK', 'ADD', self.BookFields)

    def add_nasdaq_book_handler(self, handler):
        '''
        Register a function to handle level two NASDAQ book data as it is
        updated See :ref:`registering_handlers` for details.
        '''
        self._add_handler('NASDAQ_BOOK',
            self._BookHandler(handler, self.BookFields))

    ##########################################################################
    # OPTIONS_BOOK

    async def options_book_subs(self, symbols):
        '''
        Subscribe to the level two order book for options.

        :param symbols: Option symbols to subscribe to.
        '''
        await self._service_op(symbols, 'OPTIONS_BOOK', 'SUBS',
                               self.BookFields,
                               fields=self.BookFields.all_fields())

    async def options_book_unsubs(self, symbols):
        '''
        Un-Subscribe to the level two order book for options.

        :param symbols: Option symbols to unsubscribe from.
        '''
        await self._service_op(symbols, 'OPTIONS_BOOK', 'UNSUBS')

    async def options_book_add(self, symbols):
        '''
        Add to the level two order book for options.

        :param symbols: Option symbols to add to the subscription.
        '''
        await self._service_op(symbols, 'OPTIONS_BOOK', 'ADD', self.BookFields)

    def add_options_book_handler(self, handler):
        '''
        Register a function to handle level two options book data as it is
        updated See :ref:`registering_handlers` for details.
        '''
        self._add_handler('OPTIONS_BOOK',
            self._BookHandler(handler, self.BookFields))

    ##########################################################################
    # SCREENER_EQUITY/SCREENER_OPTION

    class ScreenerFields(_BaseFieldEnum):
        #: The symbol used to look up either actives, gainers or losers
        SYMBOL = 0

        #: Market snapshot timestamp in milliseconds since Epoch
        TIMESTAMP = 1

        #: Field to sort on
        SORT_FIELD = 2

        #: Frequency of data to sort
        FREQUENCY = 3

        #: Array of fields
        ITEMS = 4

    async def screener_equity_subs(self, symbols):
        '''
        Subscribe to Screener Equity.

        :param symbols: Screener keys such as ``$SPX_VOLUME_5``.
        '''
        await self._service_op(symbols, 'SCREENER_EQUITY', 'SUBS', self.ScreenerFields)

    async def screener_equity_unsubs(self, symbols):
        '''
        Un-Subscribe to Screener Equity.

        :param symbols: Screener keys to unsubscribe from.
        '''
        await self._service_op(symbols, 'SCREENER_EQUITY', 'UNSUBS')

    async def screener_equity_add(self, symbols):
        '''
        Add symbols to the Screener Equity list.

        :param symbols: Screener keys to add to the subscription.
        '''
        await self._service_op(symbols, 'SCREENER_EQUITY', 'ADD', self.ScreenerFields)

    def add_screener_equity_handler(self, handler):
        '''
        Register a function to handle Screener Equity data as it is
        updated See :ref:`registering_handlers` for details.
        '''
        self._add_handler('SCREENER_EQUITY',
            _Handler(handler, self.ScreenerFields))

    async def screener_option_subs(self, symbols):
        '''
        Subscribe to Screener Option.

        :param symbols: Screener keys such as ``OPTION_CALL_VOLUME_5``.
        '''
        await self._service_op(symbols, 'SCREENER_OPTION', 'SUBS', self.ScreenerFields)

    async def screener_option_unsubs(self, symbols):
        '''
        Un-Subscribe to Screener Option.

        :param symbols: Screener keys to unsubscribe from.
        '''
        await self._service_op(symbols, 'SCREENER_OPTION', 'UNSUBS')

    async def screener_option_add(self, symbols):
        '''
        Add symbols to the Screener Option list.

        :param symbols: Screener keys to add to the subscription.
        '''
        await self._service_op(symbols, 'SCREENER_OPTION', 'ADD', self.ScreenerFields)

    def add_screener_option_handler(self, handler):
        '''
        Register a function to handle Screener Option data as it is
        updated See :ref:`registering_handlers` for details.
        '''
        self._add_handler('SCREENER_OPTION',
            _Handler(handler, self.ScreenerFields))
