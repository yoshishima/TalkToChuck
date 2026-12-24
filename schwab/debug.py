import atexit
from collections import defaultdict, deque
import datetime
from decimal import Decimal
import enum
import functools
import inspect
import json
import logging
import re
import sys
import threading
from urllib.parse import urlsplit
import schwab


_DEFAULT_MAX_RESPONSE_BYTES = 32 * 1024
_CAPTURE_RESPONSE_LIMITS = {}
_CAPTURE_LOCK = threading.Lock()
_DEFAULT_MAX_TRANSIENT_REDACTIONS = 10_000
_DEFAULT_MAX_PERSISTENT_PER_LABEL = 32
_DEFAULT_MAX_LOG_MESSAGES = 10_000
_DEFAULT_MAX_LOG_CHARS = 10 * 1024 * 1024

# Placeholders are written in two phases through characters from the
# supplementary private-use planes, so a short registered string can never be
# replaced again inside a placeholder that was already inserted.
_SENTINEL_BASE = 0xF0000
_SENTINEL_LIMIT = 0x10FFFD - _SENTINEL_BASE
_SENTINEL_RE = re.compile('[\U000F0000-\U0010FFFF]')

# Market-data words that contain "id" without being identifiers, such as
# "bidPrice" or "midPrice". Removed before matching sensitive key patterns.
_NON_IDENTIFIER_WORDS = ('bid', 'mid')
_MARKET_STREAM_SERVICES = frozenset((
    'CHART_EQUITY', 'CHART_FUTURES', 'LEVELONE_EQUITIES', 'LEVELONE_FOREX',
    'LEVELONE_FUTURES', 'LEVELONE_FUTURES_OPTIONS', 'LEVELONE_OPTIONS',
    'NASDAQ_BOOK', 'NYSE_BOOK', 'OPTIONS_BOOK', 'SCREENER_EQUITY',
    'SCREENER_OPTION'))


def get_logger():
    return get_redacted_logger(__name__)


class _LazyRedactedMessage:
    def __init__(self, msg, args):
        self.msg = msg
        self.args = args
        self.rendered = None

    def __str__(self):
        if self.rendered is not None:
            return self.rendered
        try:
            message = str(self.msg)
            if self.args:
                message = message % self.args
        except Exception as e:
            # Logging must never change program behaviour. Drop the
            # unformattable arguments rather than emitting them unredacted.
            message = '<unformattable log record: {}>'.format(type(e).__name__)
        self.rendered = schwab.LOG_REDACTOR.redact(message)
        self.msg = None
        self.args = None
        return self.rendered


class _LazyExceptionRecord(logging.LogRecord):
    """Render and cache sanitized exception text on the first formatter access."""

    def __getattr__(self, name):
        if name != 'exc_text':
            raise AttributeError(name)
        self.exc_text = None
        if self.exc_info:
            text = logging.Formatter().formatException(self.exc_info)
            self.exc_text = schwab.LOG_REDACTOR.redact(text)
        return self.exc_text

    def getMessage(self):
        # Format strings can also reference %(exc_text)s through vars(record).
        self.exc_text
        return super().getMessage()


class _RedactingFilter(logging.Filter):
    def filter(self, record):
        record.msg = _LazyRedactedMessage(record.msg, record.args)
        record.args = ()
        if type(record) is logging.LogRecord and record.exc_info and not record.exc_text:
            # Python 3.12 logger filters can pass a replacement to all handlers.
            lazy = _LazyExceptionRecord.__new__(_LazyExceptionRecord)
            lazy.__dict__ = vars(record).copy()
            del lazy.exc_text
            record = lazy
        elif not isinstance(record, _LazyExceptionRecord):
            # Preserve the behavior of application-defined LogRecord subclasses.
            if record.exc_info and not record.exc_text:
                record.exc_text = logging.Formatter().formatException(record.exc_info)
            if record.exc_text:
                record.exc_text = schwab.LOG_REDACTOR.redact(record.exc_text)
        if record.stack_info:
            record.stack_info = schwab.LOG_REDACTOR.redact(record.stack_info)
        return record


_REDACTING_FILTER = _RedactingFilter()


class _SchwabHttpFilter(logging.Filter):
    '''Hide Schwab URLs in httpx's shared request logger.'''
    def filter(self, record):
        if (record.msg == 'HTTP Request: %s %s "%s %d %s"'
                and isinstance(record.args, tuple) and len(record.args) == 5):
            args = list(record.args)
            try:
                parsed = urlsplit(str(args[1]))
                if parsed.hostname and parsed.hostname.lower() == 'api.schwabapi.com':
                    args[1] = 'https://api.schwabapi.com/<redacted>'
                    record.args = tuple(args)
            except (ValueError, TypeError):
                # A malformed URL must not escape via diagnostic logging.
                args[1] = '<url omitted>'
                record.args = tuple(args)
        return True


class _WebsocketFrameFilter(logging.Filter):
    def filter(self, record):
        if record.msg in ('< %s', '> %s'):
            record.msg = 'WebSocket frame omitted'
            record.args = ()
        return True


_HTTP_FILTER = _SchwabHttpFilter()
_WEBSOCKET_FILTER = _WebsocketFrameFilter()
logging.getLogger('httpx2').addFilter(_HTTP_FILTER)


def get_websocket_logger():
    logger = get_redacted_logger('schwab.websocket')
    logger.addFilter(_WEBSOCKET_FILTER)
    # Frame omission must run before the general filter renders the record.
    logger.removeFilter(_REDACTING_FILTER)
    logger.addFilter(_REDACTING_FILTER)
    return logger


def get_redacted_logger(name):
    logger = logging.getLogger(name)
    logger.addFilter(_REDACTING_FILTER)
    return logger


def redact_json(payload, *, stream=False):
    '''Sanitize structured payloads without retaining their values globally.

    Never raises: payloads that cannot be rendered, such as cyclic ones, are
    replaced by a short marker so that logging cannot change behaviour.'''
    try:
        return _redact_json(payload, stream=stream)
    except (TypeError, ValueError, RecursionError) as e:
        return '<unloggable payload: {}>'.format(type(e).__name__)


def _redact_json(payload, *, stream=False):
    redactor = LogRedactor()
    register_redactions(payload, redactor=redactor, stream=stream)
    # Redact values before serialization as well as afterwards, so escaped
    # quotes, backslashes and Unicode cannot bypass string replacement.
    def sanitize(value):
        if isinstance(value, dict):
            sanitized = {}
            for key, item in value.items():
                if stream and key == 'content' and value.get('service') == 'ACCT_ACTIVITY':
                    # Numeric wire fields contain account numbers and opaque order details.
                    sanitized[key] = '<account activity omitted>'
                else:
                    sanitized[key] = sanitize(item)
            return sanitized
        if isinstance(value, list):
            return [sanitize(item) for item in value]
        if (str(value) in redactor.redacted_strings
                or str(value) in schwab.LOG_REDACTOR.redacted_strings):
            return schwab.LOG_REDACTOR.redact(redactor.redact(str(value)))
        if isinstance(value, str):
            return schwab.LOG_REDACTOR.redact(redactor.redact(value))
        return value
    text = json.dumps(sanitize(payload), default=_log_default)
    return schwab.LOG_REDACTOR.redact(text)


def _log_default(value):
    '''Render values json.dumps cannot serialize. Rendered values are strings,
    so they still pass through string redaction.'''
    if isinstance(value, (Decimal, datetime.date, datetime.time,
                          datetime.timedelta)):
        return str(value)
    if isinstance(value, enum.Enum):
        return str(value.value)
    return '<{}>'.format(type(value).__name__)


def _synchronized(method):
    @functools.wraps(method)
    def locked(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return locked


class LogRedactor:
    '''
    Collects strings that should not be emitted and replaces them with safe
    placeholders.
    '''

    def __init__(self, *, max_transient_entries=_DEFAULT_MAX_TRANSIENT_REDACTIONS,
                 max_persistent_per_label=_DEFAULT_MAX_PERSISTENT_PER_LABEL):
        self._lock = threading.RLock()
        self.redacted_strings = {}
        self.label_counts = defaultdict(int)
        self.max_transient_entries = max_transient_entries
        self.max_persistent_per_label = max_persistent_per_label
        self._persistent_strings = set()
        # Persistent strings per label, oldest first. Each token refresh
        # registers new tokens under the same labels, so only the most recent
        # values are kept; superseded tokens have expired.
        self._persistent_by_label = defaultdict(deque)
        self._by_length = {}
        self._lengths = ()
        self._registration_order = 0
        self._transient_limit_reached = False

    @_synchronized
    def register(self, string, label, *, persistent=True):
        '''
        Registers a string that should not be emitted and the label with with
        which it should be replaced.
        '''
        if string is None:
            return True
        string = str(string)
        if not string:
            return True
        if string in self.redacted_strings:
            if persistent and string not in self._persistent_strings:
                self._remember_persistent(
                        string, self.redacted_strings[string][0])
            return True

        if (not persistent and
                len(self.redacted_strings) - len(self._persistent_strings) >=
                self.max_transient_entries):
            self._transient_limit_reached = True
            return False

        self.label_counts[label] += 1
        self.redacted_strings[string] = (label, self.label_counts[label])
        length = len(string)
        if length not in self._by_length:
            self._by_length[length] = {}
            self._lengths = sorted(self._by_length, reverse=True)
        self._by_length[length][string] = self._registration_order
        self._registration_order += 1
        if persistent:
            self._remember_persistent(string, label)
        return True

    def _remember_persistent(self, string, label):
        self._persistent_strings.add(string)
        history = self._persistent_by_label[label]
        history.append(string)
        while len(history) > self.max_persistent_per_label:
            evicted = history.popleft()
            self._persistent_strings.discard(evicted)
            self.redacted_strings.pop(evicted, None)
            bucket = self._by_length[len(evicted)]
            del bucket[evicted]
            if not bucket:
                del self._by_length[len(evicted)]
                self._lengths = sorted(self._by_length, reverse=True)

    @property
    @_synchronized
    def transient_limit_reached(self):
        return self._transient_limit_reached

    @_synchronized
    def clear_transient(self):
        self.redacted_strings = {
            string: label
            for string, label in self.redacted_strings.items()
            if string in self._persistent_strings
        }
        self.label_counts = defaultdict(int)
        for label, count in self.redacted_strings.values():
            self.label_counts[label] = max(self.label_counts[label], count)
        self._by_length = {
            length: retained for length, bucket in self._by_length.items()
            if (retained := {s: order for s, order in bucket.items()
                             if s in self._persistent_strings})
        }
        self._lengths = sorted(self._by_length, reverse=True)
        self._transient_limit_reached = False

    @_synchronized
    def redact(self, msg):
        '''
        Scans the string for secret strings and returns a sanitized version with
        the secrets replaced with placeholders.
        '''
        if not self.redacted_strings:
            return msg
        if (len(self.redacted_strings) > _SENTINEL_LIMIT
                or _SENTINEL_RE.search(msg) is not None):
            return self._redact_in_place(msg)

        # Replace longest first, and break equal-length ties by registration
        # order. Only original text can match, never an inserted placeholder.
        entries = self._matching_strings(msg)
        placeholders = []
        for string in entries:
            if string not in msg:
                continue
            label, count = self.redacted_strings[string]
            sentinel = chr(_SENTINEL_BASE + len(placeholders))
            if len(string) <= 4 and string.isdecimal():
                msg, replacements = re.subn(
                    r'(?<![\d.])' + re.escape(string) + r'(?![\d.])',
                    lambda _: sentinel, msg)
                if not replacements:
                    continue
            else:
                msg = msg.replace(string, sentinel)
            placeholders.append(self._placeholder(label, count))
        for index, placeholder in enumerate(placeholders):
            msg = msg.replace(chr(_SENTINEL_BASE + index), placeholder)
        return msg

    def _matching_strings(self, msg):
        for length in self._lengths:
            if length > len(msg):
                continue
            bucket = self._by_length[length]
            # Native substring searches are cheap for small groups. For a
            # large group, look up windows in the log line once per length.
            if len(bucket) < 64:
                yield from (string for string in bucket if string in msg)
            else:
                matches = set()
                for start in range(len(msg) - length + 1):
                    candidate = msg[start:start + length]
                    if candidate in bucket:
                        matches.add(candidate)
                yield from sorted(matches, key=bucket.__getitem__)

    def _placeholder(self, label, count):
        return '<REDACTED {}{}>'.format(
            label, '-{}'.format(count) if self.label_counts[label] > 1 else '')

    def _redact_in_place(self, msg):
        # Fallback for messages that already contain private-use characters.
        for length in self._lengths:
            for string in self._by_length[length]:
                if string not in msg:
                    continue
                label, count = self.redacted_strings[string]
                if len(string) <= 4 and string.isdecimal():
                    msg = re.sub(
                        r'(?<![\d.])' + re.escape(string) + r'(?![\d.])',
                        lambda _: self._placeholder(label, count), msg)
                else:
                    msg = msg.replace(string, self._placeholder(label, count))
        return msg


def register_redactions_from_response(resp, *, return_sanitized=False):
    '''
    Register sensitive values from a response before its body is logged.

    Both successful and error responses are inspected because Schwab may echo
    account identifiers in an error payload. With ``return_sanitized``, return
    the sanitized JSON text (or an omission marker for non-JSON responses).
    Return None when capture is disabled and False when its limit is reached.
    '''
    with _CAPTURE_LOCK:
        byte_limit = min(_CAPTURE_RESPONSE_LIMITS.values(), default=None)
    if byte_limit is None:
        return None
    from httpx2 import ResponseNotRead

    if schwab.LOG_REDACTOR.transient_limit_reached:
        return False

    try:
        # HTTP clients have already buffered ordinary responses. Measure the
        # actual decompressed bytes; headers can be missing or describe wire size.
        try:
            content = resp.content
        except (AttributeError, ResponseNotRead):
            return '<unbuffered response body omitted>' if return_sanitized else True
        if not isinstance(content, bytes):
            return '<unbuffered response body omitted>' if return_sanitized else True
        if byte_limit == 0 or len(content) > byte_limit:
            return '<response body omitted: capture size limit>' if return_sanitized else True
        payload = resp.json()
        if inspect.isawaitable(payload):
            close = getattr(payload, 'close', None)
            if close is not None:
                close()
            return '<response body omitted>' if return_sanitized else True
        success = register_redactions(payload, persistent=False)
        if return_sanitized and success:
            return redact_json(payload)
        return success
    except (json.decoder.JSONDecodeError, UnicodeDecodeError):
        return '<non-JSON response body omitted>' if return_sanitized else True
    except (ValueError, RecursionError):
        # Python limits integer digits and nesting depth even for small JSON
        # bodies. Capture must never hide a completed request's response.
        return '<response body omitted: JSON limit reached>' if return_sanitized else True


def register_redactions(obj, key_path=None,
                        bad_patterns=(
                            'auth', 'acl', 'displayname', 'id', 'key', 'token',
                            'accountnumber', 'accounthash', 'account_hash',
                            'hashvalue', 'firstname',
                            'lastname', 'nickname'),
                        whitelisted=frozenset((
                            'requestid',
                            'token_type',
                            'legid',
                            'bidid',
                            'askid',
                            'lastid',
                            'bidsizeinlong',
                            'bidsizeindouble',
                            'bidpriceindouble')),
                        *, persistent=True, redactor=None, stream=False):
    '''
    Recursively iterates through the leaf elements of ``obj`` and registers
    elements with keys or ancestor keys matching a blacklist with the supplied
    ``Redactor`` (or the global redactor by default). A whitelisted field does
    not override a sensitive ancestor.
    '''
    if key_path is None:
        key_path = []
    if redactor is None:
        redactor = schwab.LOG_REDACTOR

    sensitive_names = {}

    def sensitive_key(key):
        name = str(key)
        if name.isdecimal():
            return False
        if name not in sensitive_names:
            sensitive_names[name] = _is_sensitive_name(
                name, bad_patterns, whitelisted)
        return sensitive_names[name]

    def visit(value, sensitive, service=None):
        if isinstance(value, (list, dict)):
            if isinstance(value, dict):
                service = value.get('service', service)
            items = enumerate(value) if isinstance(value, list) else value.items()
            for key, child in items:
                key_path.append(str(key) if isinstance(value, list) else key)
                try:
                    market_key = (stream and isinstance(service, str)
                                  and service in _MARKET_STREAM_SERVICES
                                  and key in ('key', 'keys'))
                    if not visit(child, sensitive or (
                            not market_key and sensitive_key(key)), service):
                        return False
                finally:
                    key_path.pop()
            return True
        # Ignore booleans and single-character values: they are too broad to
        # register safely as secrets.
        if (sensitive and key_path and not isinstance(value, bool)
                and len(str(value)) > 1):
            return redactor.register(
                value, '-'.join(map(str, key_path)), persistent=persistent)
        return True

    return visit(obj, any(sensitive_key(key) for key in key_path))


def _is_sensitive_name(name, bad_patterns, whitelisted):
    lower_name = name.lower()
    if lower_name in whitelisted:
        return False
    tokens = re.findall(r'[A-Z]+(?=[A-Z][a-z]|\b)|[A-Z]?[a-z]+|\d+', name)
    tokens = [token.lower() for token in tokens]
    for word in _NON_IDENTIFIER_WORDS:
        lower_name = lower_name.replace(word, '')
        tokens = [token for token in tokens if token != word]
    for bad in bad_patterns:
        if bad in ('id', 'key'):
            if (bad in tokens or lower_name.endswith(bad)
                    or (bad == 'key' and 'keys' in tokens)):
                return True
        elif bad in lower_name:
            return True
    return False


def enable_bug_report_logging(*, max_response_bytes=_DEFAULT_MAX_RESPONSE_BYTES):
    '''
    Turns on bug report logging. Will collect all logged output, redact out
    anything that should be kept secret, and emit the result at program exit.

    :param max_response_bytes: Maximum buffered HTTP body size to parse and
        redact for capture. Defaults to 32 KiB. Zero captures metadata only.

    Notes:
     * This method does a best effort redaction. Never share its output
       without verifying that all secret information is properly redacted.
     * Because this function records all logged output, it has a performance
       penalty. It should not be called in production code.
     * Capture is bounded. If the limits are reached, older messages are
       discarded and response bodies that cannot be safely redacted are
       omitted.
    '''
    _enable_bug_report_logging(max_response_bytes=max_response_bytes)


def _enable_bug_report_logging(
        output=None, loggers=None,
        max_log_messages=_DEFAULT_MAX_LOG_MESSAGES,
        max_log_chars=_DEFAULT_MAX_LOG_CHARS,
        max_response_bytes=_DEFAULT_MAX_RESPONSE_BYTES):
    '''
    Module-internal version of :func:`enable_bug_report_logging`, intended for
    use in tests.
    '''
    if type(max_response_bytes) is not int or max_response_bytes < 0:
        raise ValueError('max_response_bytes must be a nonnegative integer')
    if loggers is None:
        loggers = (
            schwab.auth.get_logger(),
            schwab.client.base.get_logger(),
            schwab.streaming.get_logger(),
            get_logger())

    class RecordingHandler(logging.Handler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.messages = deque()
            self.total_chars = 0
            self.dropped_messages = 0

        def emit(self, record):
            message = self.format(record)
            if len(message) > max_log_chars:
                message = message[:max_log_chars]

            while self.messages and (
                    len(self.messages) >= max_log_messages or
                    self.total_chars + len(message) > max_log_chars):
                removed = self.messages.popleft()
                self.total_chars -= len(removed)
                self.dropped_messages += 1

            if max_log_messages <= 0 or max_log_chars <= 0:
                self.dropped_messages += 1
                return

            self.messages.append(message)
            self.total_chars += len(message)

    handler = RecordingHandler()
    handler.setFormatter(logging.Formatter(
        '[%(filename)s:%(lineno)s:%(funcName)s] %(message)s'))

    logger_levels = {logger: logger.level for logger in loggers}
    for logger in loggers:
        logger.setLevel(logging.DEBUG)
        logger.addHandler(handler)

    with _CAPTURE_LOCK:
        _CAPTURE_RESPONSE_LIMITS[handler] = max_response_bytes

    logs_written = False

    def write_logs():
        nonlocal logs_written
        if logs_written:
            return
        logs_written = True

        try:
            for logger in loggers:
                logger.removeHandler(handler)
                logger.setLevel(logger_levels[logger])

            stream = sys.stderr if output is None else output
            if stream is None or getattr(stream, 'closed', False):
                return

            print(file=stream)
            print(' ### BEGIN REDACTED LOGS ###', file=stream)
            print(file=stream)

            if handler.dropped_messages:
                print('<{} older log messages omitted>'.format(
                        handler.dropped_messages), file=stream)
            for msg in handler.messages:
                msg = schwab.LOG_REDACTOR.redact(msg)
                print(msg, file=stream)
        except BrokenPipeError:
            # Bug-report output is best-effort, especially from an atexit
            # callback whose output may be connected to a closed pipe.
            pass
        finally:
            with _CAPTURE_LOCK:
                del _CAPTURE_RESPONSE_LIMITS[handler]
                if not _CAPTURE_RESPONSE_LIMITS:
                    schwab.LOG_REDACTOR.clear_transient()
    atexit.register(write_logs)

    get_logger().debug('schwab-api version %s', schwab.__version__)

    return write_logs
