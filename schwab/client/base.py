'''Defines the basic client and methods for creating one. This client is
completely unopinionated, and provides an easy-to-use wrapper around the Schwab
HTTP API.'''

from abc import ABC, abstractmethod
from copy import deepcopy
from decimal import Decimal, InvalidOperation
from enum import Enum

import datetime
import email.utils
import logging
import math
import random
import warnings
import re
import threading
import time
import schwab
from urllib.parse import quote

from schwab.orders.generic import OrderBuilder

from ..debug import (
    get_redacted_logger, redact_json, register_redactions_from_response)
from ..utils import EnumEnforcer, LazyLog


def get_logger():
    return get_redacted_logger(__name__)


def _path_segment(value, *, identifier=False):
    '''Validate identifiers and encode a single, nonempty URL path segment.'''
    value = str(value)
    if (not value or value in ('.', '..') or
            (identifier and not re.fullmatch(r'[A-Za-z0-9_-]+', value))):
        raise ValueError('invalid URL path component: {!r}'.format(value))
    return quote(value, safe='')


def _order_payload(order_spec, *, preview=False):
    # Build or snapshot now, before the async client returns a coroutine.
    # Authlib may wait for token refresh before serializing the request.
    if isinstance(order_spec, OrderBuilder):
        return _preview_order_from_builder(order_spec) if preview else order_spec.build()
    return deepcopy(order_spec)


def _preview_order_from_builder(order_spec):
    '''Translate the supported order-builder fields to the preview schema.'''
    order = order_spec.build()
    field_names = {
        'session': 'session', 'duration': 'duration', 'orderType': 'orderType',
        'complexOrderStrategyType': 'strategy', 'quantity': 'quantity',
        'price': 'price', 'orderStrategyType': 'orderStrategyType',
    }
    unsupported = set(order) - set(field_names) - {'orderLegCollection'}
    if unsupported:
        raise ValueError('OrderBuilder fields not supported by preview schema: '
                         + ', '.join(sorted(unsupported)))
    strategy = {dest: order[src] for src, dest in field_names.items()
                if src in order}
    if 'price' in strategy:
        try:
            exact_price = Decimal(str(strategy['price']))
            price = float(exact_price)
        except (InvalidOperation, TypeError, ValueError, OverflowError) as exc:
            raise ValueError('preview price must be a finite number') from exc
        if not math.isfinite(price):
            raise ValueError('preview price must be a finite number')
        if Decimal(str(price)) != exact_price:
            raise ValueError('preview price cannot be represented without loss of precision')
        strategy['price'] = price
    if 'orderLegCollection' in order:
        legs = []
        for leg in order['orderLegCollection']:
            extra = set(leg) - {'instruction', 'instrument', 'quantity'}
            instrument = leg.get('instrument', {})
            extra_instrument = set(instrument) - {'assetType', 'symbol'}
            if extra or extra_instrument:
                raise ValueError('OrderBuilder leg has fields not supported '
                                 'by the preview schema')
            preview_leg = {key: leg[key] for key in ('instruction', 'quantity')
                           if key in leg}
            if 'symbol' in instrument:
                preview_leg['finalSymbol'] = instrument['symbol']
            if 'assetType' in instrument:
                preview_leg['assetType'] = instrument['assetType']
            legs.append(preview_leg)
        strategy['orderLegs'] = legs
    return {'orderStrategy': strategy}


class _ContextualValueEnum(Enum):
    '''Enum whose distinct members can share the same API value.'''

    def __new__(cls, context, api_value):
        obj = object.__new__(cls)
        obj._value_ = (context, api_value)
        obj._api_value = api_value
        obj.context = context
        return obj

    @property
    def value(self):
        return self._api_value

    @classmethod
    def _missing_(cls, value):
        # Preserve construction from the numeric API value. If multiple
        # members share that value, return the first one as Enum did when the
        # later declarations were aliases.
        for member in cls:
            if member.value == value:
                return member
        return None


##########################################################################
# Client

class BaseClient(EnumEnforcer, ABC):
    # This docstring will appears as documentation for __init__
    '''A basic, completely unopinionated client. This client provides the most
    direct access to the API possible. All methods return the raw response which
    was returned by the underlying API call, and the user is responsible for
    checking status codes. For methods which support responses, they can be
    found in the response object's ``json()`` method.'''

    def __init__(self, api_key, session, *, enforce_enums=True,
                 token_metadata=None):
        '''Create a new client with the given API key and session. Set
        `enforce_enums=False` to disable strict input type checking.'''
        super().__init__(enforce_enums)

        self.api_key = api_key
        self.session = session

        # Logging-related fields
        self.logger = get_logger()
        self.request_number = 0
        self._request_number_lock = threading.Lock()
        self._get_retry_count = 0
        self._get_retry_backoff = 0.5
        self._get_retry_max_delay = 30.0
        self._order_min_interval = 0.0
        self._order_raise_for_status = False
        self._last_order_request = None

        schwab.LOG_REDACTOR.register(api_key, 'API_KEY')

        self.token_metadata = token_metadata

        # Set the default timeout configuration
        self.set_timeout(30.0)

    @abstractmethod
    def _get_request(self, path, params):
        raise NotImplementedError

    @abstractmethod
    def _post_request(self, path, data):
        raise NotImplementedError

    @abstractmethod
    def _put_request(self, path, data):
        raise NotImplementedError

    @abstractmethod
    def _delete_request(self, path):
        raise NotImplementedError

    # XXX: This class's tests perform monkey patching to inject synthetic values
    # of utcnow(). To avoid being confused by this, capture these values here so
    # we can use them later.
    _DATETIME = datetime.datetime
    _DATE = datetime.date

    def _log_request(self, method, dest, payload=None):
        '''Log requests without exposing account/order identifiers.'''
        req_num = self._req_num()
        if not self.logger.isEnabledFor(logging.DEBUG):
            return req_num

        log_dest = re.sub(
            r'/(accounts|orders|transactions)/(?!accountNumbers(?:/|$))[^/]+',
            r'/\1/<REDACTED>', dest)
        if payload is None:
            self.logger.debug('Req %s: %s to %s', req_num, method, log_dest)
        else:
            self.logger.debug('Req %s: %s to %s, %s=%s',
                              req_num, method, log_dest,
                              'params' if method == 'GET' else 'json',
                              LazyLog(lambda: redact_json(payload)))
        return req_num

    def _log_response(self, resp, req_num):
        if not self.logger.isEnabledFor(logging.DEBUG):
            return

        redaction_status = register_redactions_from_response(
                resp, return_sanitized=True)
        if redaction_status is False:
            response_text = '<response omitted: redaction limit reached>'
        elif redaction_status is None:
            # Account balances, positions and other financial data do not
            # necessarily have recognizable sensitive keys. Ordinary logging
            # includes metadata only; payload capture requires explicit opt-in.
            response_text = '<response body omitted>'
        else:
            response_text = redaction_status
        self.logger.debug('Req %s: response: %s, content=%s',
            req_num, resp.status_code, response_text)

    def _req_num(self):
        with self._request_number_lock:
            self.request_number += 1
            return self.request_number

    def configure_get_retries(self, max_retries: int = 0, *, backoff: float = 0.5,
                              max_delay: float = 30.0) -> None:
        '''Opt into retries for transient GET transport failures and responses
        with status 429, 500, 502, 503 or 504.

        Retry-After is respected; a delay greater than max_delay stops retries.
        Configure this before sharing the client between threads or tasks.
        '''
        if type(max_retries) is not int or max_retries < 0:
            raise ValueError('max_retries must be a nonnegative integer')
        for name, value in (('backoff', backoff), ('max_delay', max_delay)):
            if (type(value) not in (int, float) or not math.isfinite(value)
                    or value < 0):
                raise ValueError('{} must be a nonnegative finite number'.format(name))
        self._get_retry_count = max_retries
        self._get_retry_backoff = backoff
        self._get_retry_max_delay = max_delay

    def configure_order_requests(self, *, min_interval=0.0, raise_for_status=False):
        '''Configure spacing and optional HTTP errors for order mutations.

        Orders are never retried. Configure before concurrent client use.
        '''
        if (type(min_interval) not in (int, float)
                or not math.isfinite(min_interval) or min_interval < 0):
            raise ValueError('min_interval must be a nonnegative finite number')
        if type(raise_for_status) is not bool:
            raise ValueError('raise_for_status must be a bool')
        self._order_min_interval = float(min_interval)
        self._order_raise_for_status = raise_for_status

    @staticmethod
    def _is_order_mutation(path):
        return (path.startswith('/trader/v1/accounts/')
                and (path.endswith('/orders') or '/orders/' in path))

    def _check_order_response(self, path, response):
        if self._order_raise_for_status and self._is_order_mutation(path):
            response.raise_for_status()

    def _get_retry_delay(self, response, attempt):
        if (attempt >= self._get_retry_count or (response is not None
                and response.status_code not in (429, 500, 502, 503, 504))):
            return None
        value = response.headers.get('Retry-After') if response is not None else None
        delay = min(self._get_retry_backoff * (2 ** min(attempt, 30)),
                    self._get_retry_max_delay)
        if value:
            try:
                delay = float(value)
            except ValueError:
                try:
                    when = email.utils.parsedate_to_datetime(value)
                    if when.tzinfo is None:
                        when = when.replace(tzinfo=datetime.timezone.utc)
                    delay = (when - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
                except (TypeError, ValueError, OverflowError):
                    return None
            if not math.isfinite(delay) or delay > self._get_retry_max_delay:
                return None
            delay = max(0.0, delay)
        return delay if value else random.uniform(0, delay)

    def _get_transport_retry_delay(self, exc, dest, attempt):
        # A GET can first trigger an OAuth refresh. Never replay a failed
        # refresh POST as though it were the requested GET.
        try:
            request = exc.request
        except RuntimeError:
            request = None
        if (request is not None and
                (request.method != 'GET'
                 or str(request.url).split('?', 1)[0] != dest)):
            return None
        return self._get_retry_delay(None, attempt)

    def _assert_type(self, name, value, exp_types):
        if any(isinstance(value, t) for t in exp_types):
            return
        # Only build the descriptive message on failure.
        value_type = type(value)
        value_type_name = '{}.{}'.format(
            value_type.__module__, value_type.__name__)
        exp_type_names = ['{}.{}'.format(
            t.__module__, t.__name__) for t in exp_types]
        if len(exp_types) == 1:
            error_str = "expected type '{}' for {}, got '{}'".format(
                exp_type_names[0], name, value_type_name)
        else:
            error_str = "expected type in ({}) for {}, got '{}'".format(
                ', '.join(exp_type_names), name, value_type_name)
        raise ValueError(error_str)

    def _validate_bool(self, name, value):
        if value is not None and type(value) is not bool:
            raise ValueError(
                "value of '{}' must be either True or False".format(name))
        return value

    def _format_date_as_iso(self, var_name, dt, *, end_bound=False,
                            stacklevel=3):
        '''Format in UTC; date-only end bounds advance to the next midnight.

        Naive datetimes are interpreted as UTC and emit a ``UserWarning``,
        matching the price-history methods.'''
        self._assert_type(var_name, dt, [self._DATE, self._DATETIME])

        if not isinstance(dt, self._DATETIME):
            if end_bound:
                dt = dt + datetime.timedelta(days=1)
            dt = datetime.datetime(
                    year=dt.year, month=dt.month, day=dt.day,
                    tzinfo=datetime.timezone.utc)
        elif dt.tzinfo is None:
            warnings.warn(
                'Naive {} is interpreted as UTC, not local time; pass a '
                'timezone-aware datetime.'.format(var_name),
                UserWarning, stacklevel=stacklevel)
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        else:
            dt = dt.astimezone(datetime.timezone.utc)

        return dt.isoformat(timespec='milliseconds').replace('+00:00', 'Z')

    def _format_date_as_day(self, var_name, dt):
        '''Formats datetime or date objects as YYYY-MM-DD'''
        self._assert_type(var_name, dt, [self._DATE])

        return dt.strftime('%Y-%m-%d')


    def _format_date_as_millis(self, var_name, dt):
        'Converts datetime objects to compatible millisecond values'
        self._assert_type(var_name, dt, [self._DATETIME])

        if dt.tzinfo is None:
            warnings.warn(
                'Naive {} is interpreted as UTC, not local time; pass a '
                'timezone-aware datetime.'.format(var_name),
                UserWarning, stacklevel=3)
            dt = dt.replace(tzinfo=datetime.timezone.utc)

        return int(dt.timestamp() * 1000)


    def set_timeout(self, timeout):
        '''Sets the timeout configuration for this client. Applies to all HTTP 
        calls.

        :param timeout: ``httpx2`` timeout configuration. Passed directly to
                        underlying ``httpx2`` library. See
                        `here <https://httpx2.pydantic.dev/advanced/
                        #setting-a-default-timeout-on-a-client>`__ for
                        examples.'''
        self.session.timeout = timeout

    def token_age(self):
        '''Get the age of the token used to create this client, in seconds. For 
        users who prefer to proactively delete their token files before the 
        become expired, this method can offer a hint for when to do so.

        Note that the actual expiration is governed by Schwab's internal 
        implementation, and the token might become expired sooner *or* later 
        than the documented seven day term.'''
        return self.token_metadata.token_age()

    def configure_refresh_fallback(self, *, transient=True,
                                   allow_oauth_errors=False,
                                   min_valid_seconds=30.0,
                                   retry_cooldown=0.0):
        '''Configure fallback to an unexpired token after a refresh failure.

        OAuth rejections are propagated unless explicitly allowed. Configure
        before sharing the client between threads or tasks.
        '''
        if type(transient) is not bool or type(allow_oauth_errors) is not bool:
            raise ValueError('refresh fallback options must be bools')
        if (type(min_valid_seconds) not in (int, float)
                or not math.isfinite(min_valid_seconds) or min_valid_seconds < 0):
            raise ValueError('min_valid_seconds must be a nonnegative finite number')
        if (type(retry_cooldown) not in (int, float)
                or not math.isfinite(retry_cooldown) or retry_cooldown < 0):
            raise ValueError('retry_cooldown must be a nonnegative finite number')
        if not hasattr(self.session, '_schwab_refresh_fallback'):
            raise ValueError('refresh fallback requires a session created by schwab.auth')
        self.session._schwab_refresh_fallback = {
            'transient': transient, 'allow_oauth_errors': allow_oauth_errors,
            'min_valid_seconds': float(min_valid_seconds),
            'retry_cooldown': float(retry_cooldown)}

    def _background_refresh_delay(self):
        '''Seconds until Authlib's refresh window, or a periodic recheck.'''
        token = getattr(self.session, 'token', None)
        expiry = token.get('expires_at') if isinstance(token, dict) else None
        leeway = getattr(self.session, 'leeway', 300)
        if (type(expiry) not in (int, float) or not math.isfinite(expiry)
                or type(leeway) not in (int, float) or not math.isfinite(leeway)):
            return 60.0
        return max(0.0, expiry - leeway - time.time() + 0.1)


    ##########################################################################
    # Accounts

    class Account:
        class Fields(Enum):
            '''Account fields passed to :meth:`get_account` and
            :meth:`get_accounts`'''
            POSITIONS = 'positions'

    def get_account(self, account_hash, *, fields=None):
        '''Account balances, positions, and orders for a given account hash..

        :param fields: Balances displayed by default, additional fields can be
                       added here by adding values from :class:`Account.Fields`.
        '''
        fields = self.convert_enum_iterable(fields, self.Account.Fields)

        params = {}
        if fields:
            params['fields'] = ','.join(fields)

        path = '/trader/v1/accounts/{}'.format(
                _path_segment(account_hash, identifier=True))
        return self._get_request(path, params)

    def get_account_numbers(self):
        '''
        Returns a list of account-number/account-hash mappings available to this
        token. Account hashes should be used whenever referring to an account in
        API calls.
        '''
        path = '/trader/v1/accounts/accountNumbers'
        return self._get_request(path, {})

    def get_accounts(self, *, fields=None):
        '''Account balances, positions, and orders for all linked accounts. Note 
        this method does not return account hashes. See 
        :ref:`this method <account_hashes_method>` for more detail.

        :param fields: Balances displayed by default, additional fields can be
                       added here by adding values from :class:`Account.Fields`.
        '''
        fields = self.convert_enum_iterable(fields, self.Account.Fields)

        params = {}
        if fields:
            params['fields'] = ','.join(fields)

        path = '/trader/v1/accounts'
        return self._get_request(path, params)


    ##########################################################################
    # Orders

    def get_order(self, order_id, account_hash):
        '''Get a specific order for a specific account by its order ID'''
        path = '/trader/v1/accounts/{}/orders/{}'.format(
                _path_segment(account_hash, identifier=True),
                _path_segment(order_id, identifier=True))
        return self._get_request(path, {})

    def cancel_order(self, order_id, account_hash):
        '''Cancel a specific order for a specific account'''
        path = '/trader/v1/accounts/{}/orders/{}'.format(
                _path_segment(account_hash, identifier=True),
                _path_segment(order_id, identifier=True))
        return self._delete_request(path)

    class Order:
        class Status(Enum):
            '''Order statuses passed to :meth:`get_orders_for_account` and
            :meth:`get_orders_for_all_linked_accounts`'''
            AWAITING_PARENT_ORDER = 'AWAITING_PARENT_ORDER'
            AWAITING_CONDITION = 'AWAITING_CONDITION'
            AWAITING_STOP_CONDITION = 'AWAITING_STOP_CONDITION'
            AWAITING_MANUAL_REVIEW = 'AWAITING_MANUAL_REVIEW'
            ACCEPTED = 'ACCEPTED'
            AWAITING_UR_OUT = 'AWAITING_UR_OUT'
            PENDING_ACTIVATION = 'PENDING_ACTIVATION'
            QUEUED = 'QUEUED'
            WORKING = 'WORKING'
            REJECTED = 'REJECTED'
            PENDING_CANCEL = 'PENDING_CANCEL'
            CANCELED = 'CANCELED'
            PENDING_REPLACE = 'PENDING_REPLACE'
            REPLACED = 'REPLACED'
            FILLED = 'FILLED'
            EXPIRED = 'EXPIRED'
            NEW = 'NEW'
            AWAITING_RELEASE_TIME = 'AWAITING_RELEASE_TIME'
            PENDING_ACKNOWLEDGEMENT = 'PENDING_ACKNOWLEDGEMENT'
            PENDING_RECALL = 'PENDING_RECALL'
            UNKNOWN = 'UNKNOWN'

    def _make_order_query(self,
                          *,
                          default_lookback_days,
                          max_results=None,
                          from_entered_datetime=None,
                          to_entered_datetime=None,
                          status=None):
        status = self.convert_enum(status, self.Order.Status)

        if from_entered_datetime is None or to_entered_datetime is None:
            now = datetime.datetime.now(datetime.timezone.utc)
        if from_entered_datetime is None:
            from_entered_datetime = now - datetime.timedelta(
                days=default_lookback_days)
        if to_entered_datetime is None:
            to_entered_datetime = now

        # stacklevel 4 points warnings at the caller of the public method.
        params = {
            'fromEnteredTime': self._format_date_as_iso(
                'from_entered_datetime', from_entered_datetime, stacklevel=4),
            'toEnteredTime': self._format_date_as_iso(
                'to_entered_datetime', to_entered_datetime, end_bound=True,
                stacklevel=4),
        }
        # Both bounds now use the same fixed-width UTC wire format.
        if params['fromEnteredTime'] > params['toEnteredTime']:
            raise ValueError('from_entered_datetime must be at or before to_entered_datetime')

        if max_results is not None:
            params['maxResults'] = max_results

        if status:
            params['status'] = status

        return params

    def get_orders_for_account(self,
                               account_hash,
                               *,
                               max_results=None,
                               from_entered_datetime=None,
                               to_entered_datetime=None,
                               status=None):
        '''Orders for a specific account. Optionally specify a single status on 
        which to filter.

        A `published copy of Schwab's API specification
        <https://github.com/major/schwab-rs/blob/main/docs/trader_api.openapi.json>`__
        describes a maximum date range of one year between the requested start
        and end times. This client does not validate that range; Schwab
        determines which history is available and whether a request is accepted.

        :param max_results: The maximum number of orders to retrieve. The API
                            defaults to 3,000.
        :param from_entered_datetime: Specifies that no orders entered before
                                      this time should be returned. Defaults
                                      to 365 days before the current time.
        :param to_entered_datetime: Specifies that no orders entered after this
                                    time should be returned. Defaults to the
                                    current time.
        :param status: Restrict query to orders with this status. See
                       :class:`Order.Status` for options.
        '''
        path = '/trader/v1/accounts/{}/orders'.format(
                _path_segment(account_hash, identifier=True))
        return self._get_request(path, self._make_order_query(
            default_lookback_days=365,
            max_results=max_results,
            from_entered_datetime=from_entered_datetime,
            to_entered_datetime=to_entered_datetime,
            status=status))

    def get_orders_for_all_linked_accounts(self,
                                           *,
                                           max_results=None,
                                           from_entered_datetime=None,
                                           to_entered_datetime=None,
                                           status=None):
        '''Orders for all linked accounts. Optionally specify a single status on 
        which to filter.

        A `published copy of Schwab's API specification
        <https://github.com/major/schwab-rs/blob/main/docs/trader_api.openapi.json>`__
        describes a 60-day lookback from today's date for the start time on
        this endpoint. That lookback is distinct from the maximum span between
        start and end times; the specification does not give a separate maximum
        span for this endpoint.
        This client does not validate the dates, and Schwab determines which
        history is available and whether a request is accepted.

        :param max_results: The maximum number of orders to retrieve. The API
                            defaults to 3,000.
        :param from_entered_datetime: Specifies that no orders entered before
                                      this time should be returned. Defaults
                                      to 60 days before the current time.
        :param to_entered_datetime: Specifies that no orders entered after this
                                    time should be returned. Defaults to the
                                    current time.
        :param status: Restrict query to orders with this status. See
                       :class:`Order.Status` for options.
        '''
        path = '/trader/v1/orders'
        return self._get_request(path, self._make_order_query(
            default_lookback_days=60,
            max_results=max_results,
            from_entered_datetime=from_entered_datetime,
            to_entered_datetime=to_entered_datetime,
            status=status))

    def get_recent_orders_for_account(self, account_hash, *, lookback_days=1,
                                      max_results=None, status=None):
        '''Get orders entered within a bounded recent window, for polling.

        Older orders, including still-open orders, are excluded. The window
        defaults to one day and may be a positive number up to 365 days.
        '''
        if (type(lookback_days) not in (int, float)
                or not math.isfinite(lookback_days)
                or not 0 < lookback_days <= 365):
            raise ValueError('lookback_days must be greater than 0 and at most 365')
        now = datetime.datetime.now(datetime.timezone.utc)
        return self.get_orders_for_account(
            account_hash, max_results=max_results,
            from_entered_datetime=now - datetime.timedelta(days=lookback_days),
            to_entered_datetime=now, status=status)

    def place_order(self, account_hash, order_spec):
        '''Place an order for a specific account. If order creation was
        successful, the response will contain the ID of the generated order. See
        :meth:`schwab.utils.Utils.extract_order_id` for more details. Note unlike
        most methods in this library, responses for successful calls to this
        method typically do not contain ``json()`` data, and attempting to
        extract it will likely result in an exception. A timeout after sending
        leaves order state unknown; check recent orders before submitting again.'''
        path = '/trader/v1/accounts/{}/orders'.format(
                _path_segment(account_hash, identifier=True))
        return self._post_request(path, _order_payload(order_spec))

    def replace_order(self, account_hash, order_id, order_spec):
        '''Replace an existing order for an account. The existing order will be
        replaced by the new order. Once replaced, the old order will be canceled
        and a new order will be created. A timeout after sending leaves the
        outcome unknown; check both orders before taking further action.'''
        path = '/trader/v1/accounts/{}/orders/{}'.format(
                _path_segment(account_hash, identifier=True),
                _path_segment(order_id, identifier=True))
        return self._put_request(path, _order_payload(order_spec))

    def preview_order(self, account_hash, order_spec):
        '''Preview an order without submitting it.

        A dictionary is sent unchanged and should use Schwab's ``PreviewOrder``
        schema. An :class:`OrderBuilder` is converted to that schema for the
        supported simple-order fields. Builder fields without a corresponding
        preview field raise ``ValueError`` rather than being silently omitted.
        '''
        path = '/trader/v1/accounts/{}/previewOrder'.format(
                _path_segment(account_hash, identifier=True))
        return self._post_request(path, _order_payload(order_spec, preview=True))


    ##########################################################################
    # Transaction History

    class Transactions:
        class TransactionType(Enum):
            TRADE = 'TRADE'
            RECEIVE_AND_DELIVER = 'RECEIVE_AND_DELIVER'
            DIVIDEND_OR_INTEREST = 'DIVIDEND_OR_INTEREST'
            ACH_RECEIPT = 'ACH_RECEIPT'
            ACH_DISBURSEMENT = 'ACH_DISBURSEMENT'
            CASH_RECEIPT = 'CASH_RECEIPT'
            CASH_DISBURSEMENT = 'CASH_DISBURSEMENT'
            ELECTRONIC_FUND = 'ELECTRONIC_FUND'
            WIRE_OUT = 'WIRE_OUT'
            WIRE_IN = 'WIRE_IN'
            JOURNAL = 'JOURNAL'
            MEMORANDUM = 'MEMORANDUM'
            MARGIN_CALL = 'MARGIN_CALL'
            MONEY_MARKET = 'MONEY_MARKET'
            SMA_ADJUSTMENT = 'SMA_ADJUSTMENT'

    def get_transactions(
            self,
            account_hash,
            *,
            start_date=None,
            end_date=None,
            transaction_types=None,
            symbol=None):
        '''Transaction for a specific account.

        :param account_hash: Account hash corresponding to the account whose 
                             transactions should be returned.
        :param start_date: Only transactions after this date will be returned.
                           Date must be within one year of the current date. If
                           this parameter is not set, it will be set to 60 days 
                           prior to now.
                           Accepts ``datetime.date`` and ``datetime.datetime``.
        :param end_date: Only transactions before this date will be returned. If 
                         this parameter is not set, it will be set to the 
                         current time.
                         Accepts ``datetime.date`` and ``datetime.datetime``.
        :param transaction_types: Only transactions with one of the specified 
                                  types will be returned.
        :param symbol: Only transactions with the specified symbol will be
                        returned.
        '''
        # Transaction types
        if transaction_types is None:
            transaction_types = [
                    t.value for t in self.Transactions.TransactionType]
        else:
            transaction_types = self.convert_enum_iterable(
                transaction_types, self.Transactions.TransactionType)

        # Start date
        if start_date is None:
            start_date = self._format_date_as_iso(
                    'start_date',
                    datetime.datetime.now(datetime.timezone.utc)
                    - datetime.timedelta(days=60))
        else:
            start_date = self._format_date_as_iso('start_date', start_date)

        # End date
        if end_date is None:
            end_date = self._format_date_as_iso(
                    'end_date', datetime.datetime.now(datetime.timezone.utc))
        else:
            end_date = self._format_date_as_iso('end_date', end_date, end_bound=True)

        params = {
                'types':  ','.join(transaction_types),
                'startDate': start_date,
                'endDate': end_date,
        }

        if symbol is not None:
            params['symbol'] = symbol

        path = '/trader/v1/accounts/{}/transactions'.format(
                _path_segment(account_hash, identifier=True))
        return self._get_request(path, params)

    def get_transaction(self, account_hash, transaction_id):
        '''Transaction for a specific account.

        :param account_hash: Account hash corresponding to the account whose 
                             transactions should be returned.
        :param transaction_id: ID of the transaction for which to return to 
                               return data.
        '''
        path = '/trader/v1/accounts/{}/transactions/{}'.format(
            _path_segment(account_hash, identifier=True),
            _path_segment(transaction_id, identifier=True))
        return self._get_request(path, {})


    ##########################################################################
    # User Info and Preferences

    def get_user_preferences(self):
        '''Preferences for the logged in account, including all linked
        accounts.'''
        path = '/trader/v1/userPreference'
        return self._get_request(path, {})


    ##########################################################################
    # Quotes

    class Quote:
        class Fields(Enum):
            ALL = 'all'
            QUOTE = 'quote'
            FUNDAMENTAL = 'fundamental'
            EXTENDED = 'extended'
            REFERENCE = 'reference'
            REGULAR = 'regular'

    def get_quote(self, symbol, *, fields=None):
        '''
        Get a quote for one symbol. Due to limitations in URL encoding, this
        method is not recommended for symbols containing non-alphanumeric
        characters, such as the futures symbol ``/ES``. Use
        :meth:`Client.get_quotes` for those symbols.

        :param symbol: Single symbol to fetch.
        :param fields: Fields to request. If unset, return all available data. 
                       See :class:`Quote.Fields` for options.
        '''
        fields = self.convert_enum_iterable(fields, self.Quote.Fields)
        if fields:
            params = {'fields': ','.join(fields)}
        else:
            params = {}

        path = '/marketdata/v1/{}/quotes'.format(_path_segment(symbol))
        return self._get_request(path, params)

    def get_quotes(self, symbols, *, fields=None, indicative=None):
        '''Get quotes for one or more symbols. This method supports symbols
        containing non-alphanumeric characters, such as ``/ES``.

        :param symbols: Iterable of symbols to fetch.
        :param fields: Fields to request. If unset, return all available data. 
                       See :class:`Quote.Fields` for options.
        :param indicative: Set to ``True`` to include indicative quotes for
                           requested ETF symbols. Must be a boolean if provided.
        '''
        if isinstance(symbols, str):
            symbols = [symbols]

        params = {
            'symbols': ','.join(symbols)
        }

        fields = self.convert_enum_iterable(fields, self.Quote.Fields)
        if fields:
            params['fields'] = ','.join(fields)

        if indicative is not None:
            params['indicative'] = self._validate_bool(
                'indicative', indicative)

        path = '/marketdata/v1/quotes'
        return self._get_request(path, params)


    ##########################################################################
    # Option Chains

    class Options:
        class ContractType(Enum):
            CALL = 'CALL'
            PUT = 'PUT'
            ALL = 'ALL'

        class Strategy(Enum):
            SINGLE = 'SINGLE'
            ANALYTICAL = 'ANALYTICAL'
            COVERED = 'COVERED'
            VERTICAL = 'VERTICAL'
            CALENDAR = 'CALENDAR'
            STRANGLE = 'STRANGLE'
            STRADDLE = 'STRADDLE'
            BUTTERFLY = 'BUTTERFLY'
            CONDOR = 'CONDOR'
            DIAGONAL = 'DIAGONAL'
            COLLAR = 'COLLAR'
            ROLL = 'ROLL'

        class StrikeRange(Enum):
            IN_THE_MONEY = 'ITM'
            NEAR_THE_MONEY = 'NTM'
            OUT_OF_THE_MONEY = 'OTM'
            STRIKES_ABOVE_MARKET = 'SAK'
            STRIKES_BELOW_MARKET = 'SBK'
            STRIKES_NEAR_MARKET = 'SNK'
            ALL = 'ALL'

        class Type(Enum):
            STANDARD = 'S'
            NON_STANDARD = 'NS'
            ALL = 'ALL'

        class ExpirationMonth(Enum):
            JANUARY = 'JAN'
            FEBRUARY = 'FEB'
            MARCH = 'MAR'
            APRIL = 'APR'
            MAY = 'MAY'
            JUNE = 'JUN'
            JULY = 'JUL'
            AUGUST = 'AUG'
            SEPTEMBER = 'SEP'
            OCTOBER = 'OCT'
            NOVEMBER = 'NOV'
            DECEMBER = 'DEC'
            ALL = 'ALL'

        class Entitlement(Enum):
            PAYING_PRO = 'PP'
            NON_PRO = 'NP'
            NON_PAYING_PRO = 'PN'

    def get_option_chain(
            self,
            symbol,
            *,
            contract_type=None,
            strike_count=None,
            include_underlying_quote=None,
            strategy=None,
            interval=None,
            strike=None,
            strike_range=None,
            from_date=None,
            to_date=None,
            volatility=None,
            underlying_price=None,
            interest_rate=None,
            days_to_expiration=None,
            exp_month=None,
            option_type=None,
            entitlement=None):
        '''Get option chain for an optionable Symbol.

        :param contract_type: Type of contracts to return in the chain. See
                              :class:`Options.ContractType` for choices.
        :param strike_count: The number of strikes to return above and below
                             the at-the-money price.
        :param include_underlying_quote: Set to ``True`` to include a quote for
                                         the underlying alongside the options
                                         chain. Must be a boolean if provided.
        :param strategy: If passed, returns a Strategy Chain. See
                        :class:`Options.Strategy` for choices.
        :param interval: Strike interval for spread strategy chains (see
                         ``strategy`` param).
        :param strike: Return options only at this strike price.
        :param strike_range: Return options for the given range. See
                             :class:`Options.StrikeRange` for choices.
        :param from_date: Only return expirations after this date. For
                          strategies, expiration refers to the nearest term
                          expiration in the strategy. Accepts ``datetime.date``.
        :param to_date: Only return expirations before this date. For
                        strategies, expiration refers to the nearest term
                        expiration in the strategy. Accepts ``datetime.date``.
        :param volatility: Volatility to use in calculations. Applies only to
                           ``ANALYTICAL`` strategy chains.
        :param underlying_price: Underlying price to use in calculations.
                                 Applies only to ``ANALYTICAL`` strategy chains.
        :param interest_rate: Interest rate to use in calculations. Applies only
                              to ``ANALYTICAL`` strategy chains.
        :param days_to_expiration: Days to expiration to use in calculations.
                                   Applies only to ``ANALYTICAL`` strategy
                                   chains
        :param exp_month: Return only options expiring in the specified month. See
                          :class:`Options.ExpirationMonth` for choices.
        :param option_type: Types of options to return. See
                            :class:`Options.Type` for choices.
        :param entitlement: Entitlement of the client.
        '''
        contract_type = self.convert_enum(
            contract_type, self.Options.ContractType)
        strategy = self.convert_enum(strategy, self.Options.Strategy)
        strike_range = self.convert_enum(
            strike_range, self.Options.StrikeRange)
        option_type = self.convert_enum(option_type, self.Options.Type)
        exp_month = self.convert_enum(exp_month, self.Options.ExpirationMonth)
        entitlement = self.convert_enum(entitlement, self.Options.Entitlement)
        include_underlying_quote = self._validate_bool(
            'include_underlying_quote', include_underlying_quote)

        params = {
            'symbol': symbol,
        }

        if contract_type is not None:
            params['contractType'] = contract_type
        if strike_count is not None:
            params['strikeCount'] = strike_count
        if include_underlying_quote is not None:
            params['includeUnderlyingQuote'] = include_underlying_quote
        if strategy is not None:
            params['strategy'] = strategy
        if interval is not None:
            params['interval'] = interval
        if strike is not None:
            params['strike'] = strike
        if strike_range is not None:
            params['range'] = strike_range
        if from_date is not None:
            params['fromDate'] = self._format_date_as_day('from_date', from_date)
        if to_date is not None:
            params['toDate'] = self._format_date_as_day('to_date', to_date)
        if volatility is not None:
            params['volatility'] = volatility
        if underlying_price is not None:
            params['underlyingPrice'] = underlying_price
        if interest_rate is not None:
            params['interestRate'] = interest_rate
        if days_to_expiration is not None:
            params['daysToExpiration'] = days_to_expiration
        if exp_month is not None:
            params['expMonth'] = exp_month
        if option_type is not None:
            params['optionType'] = option_type
        if entitlement is not None:
            params['entitlement'] = entitlement

        path = '/marketdata/v1/chains'
        return self._get_request(path, params)


    ##########################################################################
    # Option Expiration Chain

    def get_option_expiration_chain(self, symbol):
        '''Get the available option expiration dates for a symbol.'''
        path = '/marketdata/v1/expirationchain'
        return self._get_request(path, {'symbol': symbol})

    ##########################################################################
    # Price History

    class PriceHistory:
        class PeriodType(Enum):
            DAY = 'day'
            MONTH = 'month'
            YEAR = 'year'
            YEAR_TO_DATE = 'ytd'

        class Period(_ContextualValueEnum):
            # Daily
            ONE_DAY = 'day', 1
            TWO_DAYS = 'day', 2
            THREE_DAYS = 'day', 3
            FOUR_DAYS = 'day', 4
            FIVE_DAYS = 'day', 5
            TEN_DAYS = 'day', 10

            # Monthly
            ONE_MONTH = 'month', 1
            TWO_MONTHS = 'month', 2
            THREE_MONTHS = 'month', 3
            SIX_MONTHS = 'month', 6

            # Year
            ONE_YEAR = 'year', 1
            TWO_YEARS = 'year', 2
            THREE_YEARS = 'year', 3
            FIVE_YEARS = 'year', 5
            TEN_YEARS = 'year', 10
            FIFTEEN_YEARS = 'year', 15
            TWENTY_YEARS = 'year', 20

            # Year to date
            YEAR_TO_DATE = 'ytd', 1

        class FrequencyType(Enum):
            MINUTE = 'minute'
            DAILY = 'daily'
            WEEKLY = 'weekly'
            MONTHLY = 'monthly'

        class Frequency(_ContextualValueEnum):
            # Minute
            EVERY_MINUTE = 'minute', 1
            EVERY_FIVE_MINUTES = 'minute', 5
            EVERY_TEN_MINUTES = 'minute', 10
            EVERY_FIFTEEN_MINUTES = 'minute', 15
            EVERY_THIRTY_MINUTES = 'minute', 30

            # Other frequencies
            DAILY = 'daily', 1
            WEEKLY = 'weekly', 1
            MONTHLY = 'monthly', 1

    def get_price_history(
            self,
            symbol,
            *,
            period_type=None,
            period=None,
            frequency_type=None,
            frequency=None,
            start_datetime=None,
            end_datetime=None,
            need_extended_hours_data=None,
            need_previous_close=None):
        '''Get price history for a symbol.

        :param period_type: The type of period to show.
        :param period: The number of periods to show. Do not provide this when
                       both ``start_datetime`` and ``end_datetime`` are set.
        :param frequency_type: The type of frequency with which a new candle
                               is formed.
        :param frequency: The number of the frequencyType to be included in each
                          candle.
        :param start_datetime: Start date. If omitted, the API derives it from
                               ``end_datetime`` and ``period``.
        :param end_datetime: End date. Default is previous trading day.
        :param need_extended_hours_data: Set to ``True`` to return extended
                                         hours data. Must be a boolean if
                                         provided. The API default is true.
        :param need_previous_close: Set to ``True`` to return the previous close
                                    price and date. Must be a boolean if
                                    provided.
        '''
        period_type = self.convert_enum(
            period_type, self.PriceHistory.PeriodType)
        if isinstance(period, self.PriceHistory.Period):
            if period_type is None:
                period_type = period.context
            elif period_type != period.context:
                raise ValueError('period does not match period_type')
        period = self.convert_enum(period, self.PriceHistory.Period)
        frequency_type = self.convert_enum(
            frequency_type, self.PriceHistory.FrequencyType)
        if isinstance(frequency, self.PriceHistory.Frequency):
            if frequency_type is None:
                frequency_type = frequency.context
            elif frequency_type != frequency.context:
                raise ValueError('frequency does not match frequency_type')
        frequency = self.convert_enum(
            frequency, self.PriceHistory.Frequency)
        need_extended_hours_data = self._validate_bool(
            'need_extended_hours_data', need_extended_hours_data)
        need_previous_close = self._validate_bool(
            'need_previous_close', need_previous_close)

        params = {
                'symbol': symbol,
        }

        if period_type is not None:
            params['periodType'] = period_type
        if period is not None:
            params['period'] = period
        if frequency_type is not None:
            params['frequencyType'] = frequency_type
        if frequency is not None:
            params['frequency'] = frequency
        if start_datetime is not None:
            params['startDate'] = self._format_date_as_millis(
                'start_datetime', start_datetime)
        if end_datetime is not None:
            params['endDate'] = self._format_date_as_millis(
                'end_datetime', end_datetime)
        if need_extended_hours_data is not None:
            params['needExtendedHoursData'] = need_extended_hours_data
        if need_previous_close is not None:
            params['needPreviousClose'] = need_previous_close

        path = '/marketdata/v1/pricehistory'
        return self._get_request(path, params)


    ##########################################################################
    # Price history utilities

    def __normalize_start_and_end_datetimes(self, start_datetime, end_datetime):
        if start_datetime is None:
            start_datetime = datetime.datetime(
                    year=1971, month=1, day=1,
                    tzinfo=datetime.timezone.utc)
        if end_datetime is None:
            end_datetime = datetime.datetime.now(datetime.timezone.utc)

        return start_datetime, end_datetime


    def get_price_history_every_minute(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a per-minute
        granularity. This endpoint currently appears to return up to 48 days of
        data.
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.DAY,
                frequency_type=self.PriceHistory.FrequencyType.MINUTE,
                frequency=self.PriceHistory.Frequency.EVERY_MINUTE,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_five_minutes(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a per-five-minutes
        granularity. This endpoint currently appears to return approximately
        nine months of data.
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.DAY,
                frequency_type=self.PriceHistory.FrequencyType.MINUTE,
                frequency=self.PriceHistory.Frequency.EVERY_FIVE_MINUTES,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_ten_minutes(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a per-ten-minutes
        granularity. This endpoint currently appears to return approximately
        nine months of data.
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.DAY,
                frequency_type=self.PriceHistory.FrequencyType.MINUTE,
                frequency=self.PriceHistory.Frequency.EVERY_TEN_MINUTES,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_fifteen_minutes(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a per-fifteen-minutes
        granularity. This endpoint currently appears to return approximately
        nine months of data.
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.DAY,
                frequency_type=self.PriceHistory.FrequencyType.MINUTE,
                frequency=self.PriceHistory.Frequency.EVERY_FIFTEEN_MINUTES,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_thirty_minutes(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a per-thirty-minutes
        granularity. This endpoint currently appears to return approximately
        nine months of data.
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.DAY,
                frequency_type=self.PriceHistory.FrequencyType.MINUTE,
                frequency=self.PriceHistory.Frequency.EVERY_THIRTY_MINUTES,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_day(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a daily granularity. 
        The exact period of time over which this endpoint returns data is 
        unclear, although it has been observed returning data as far back as 
        1985 (for ``AAPL``).
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.YEAR,
                frequency_type=self.PriceHistory.FrequencyType.DAILY,
                frequency=self.PriceHistory.Frequency.DAILY,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    def get_price_history_every_week(
            self, symbol, *, start_datetime=None, end_datetime=None, 
            need_extended_hours_data=None, need_previous_close=None):
        '''
        Fetch price history for a stock or ETF symbol at a weekly granularity.
        The exact period of time over which this endpoint returns data is 
        unclear, although it has been observed returning data as far back as 
        1985 (for ``AAPL``).
        '''

        start_datetime, end_datetime = self.__normalize_start_and_end_datetimes(
                start_datetime, end_datetime)

        return self.get_price_history(
                symbol,
                period_type=self.PriceHistory.PeriodType.YEAR,
                frequency_type=self.PriceHistory.FrequencyType.WEEKLY,
                frequency=self.PriceHistory.Frequency.WEEKLY,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                need_extended_hours_data=need_extended_hours_data, 
                need_previous_close=need_previous_close)


    ##########################################################################
    # Movers

    class Movers:
        class Index(Enum):
            DJI = '$DJI'
            COMPX = '$COMPX'
            SPX = '$SPX'
            NYSE = 'NYSE'
            NASDAQ = 'NASDAQ'
            OTCBB = 'OTCBB'
            INDEX_ALL = 'INDEX_ALL'
            EQUITY_ALL = 'EQUITY_ALL'
            OPTION_ALL = 'OPTION_ALL'
            OPTION_PUT = 'OPTION_PUT'
            OPTION_CALL = 'OPTION_CALL'

        class SortOrder(Enum):
            '''Sort by a particular attribute'''
            VOLUME = 'VOLUME'
            TRADES = 'TRADES'
            PERCENT_CHANGE_UP = 'PERCENT_CHANGE_UP'
            PERCENT_CHANGE_DOWN = 'PERCENT_CHANGE_DOWN'

        class Frequency(Enum):
            '''To return movers with the specified directions of up or down'''
            ZERO = 0
            ONE = 1
            FIVE = 5
            TEN = 10
            THIRTY = 30
            SIXTY = 60
        

    def get_movers(self, index, *, sort_order=None, frequency=None):
        '''Get a list of the top ten movers for a given index.

        :param index: Category of mover. See :class:`Movers.Index` for valid 
                      values.
        :param sort_order: Order in which to return values. See 
                           :class:`Movers.SortOrder for valid values`
        :param frequency: Only return movers that saw this magnitude or greater. 
                          See :class:`Movers.Frequency` for valid values.
        '''
        index = self.convert_enum(index, self.Movers.Index)
        sort_order = self.convert_enum(sort_order, self.Movers.SortOrder)
        frequency = self.convert_enum(frequency, self.Movers.Frequency)

        path = '/marketdata/v1/movers/{}'.format(_path_segment(index))

        params = {}
        if sort_order is not None:
            params['sort'] = sort_order
        if frequency is not None:
            params['frequency'] = str(frequency)

        return self._get_request(path, params)


    ##########################################################################
    # Market Hours

    class MarketHours:
        class Market(Enum):
            EQUITY = 'equity'
            OPTION = 'option'
            BOND = 'bond'
            FUTURE = 'future'
            FOREX = 'forex'

    def get_market_hours(self, markets, *, date=None):
        '''Retrieve market hours for specified markets

        :param markets: Markets for which to return trading hours.
        :param date: Date for which to return market hours. Accepts values up to 
                     one year from today. Accepts ``datetime.date``.
        '''
        markets = self.convert_enum_iterable(markets, self.MarketHours.Market)

        # Comma-separated like every other multi-valued parameter in this
        # client and like upstream schwab-py.
        params = {
                'markets': ','.join(markets)
        }
        if date is not None:
            params['date'] = self._format_date_as_day('date', date)

        return self._get_request('/marketdata/v1/markets', params)

    def get_market_hours_for_market(self, market, *, date=None):
        '''Retrieve market hours for a single market.

        :param market: Market for which to return trading hours.
        :param date: Date for which to return market hours. Accepts values up to
                     one year from today. Accepts ``datetime.date``.
        '''
        market = self.convert_enum(market, self.MarketHours.Market)

        params = {}
        if date is not None:
            params['date'] = self._format_date_as_day('date', date)

        path = '/marketdata/v1/markets/{}'.format(_path_segment(market))
        return self._get_request(path, params)


    ##########################################################################
    # Instrument

    class Instrument:
        class Projection(Enum):
            SYMBOL_SEARCH = 'symbol-search'
            SYMBOL_REGEX = 'symbol-regex'
            DESCRIPTION_SEARCH = 'desc-search'
            DESCRIPTION_REGEX = 'desc-regex'
            SEARCH = 'search'
            FUNDAMENTAL = 'fundamental'

    def get_instruments(self, symbols, projection):
        '''Get instrument details by using different search methods. Also used 
        to get fundamental instrument data by use of the ``FUNDAMENTAL`` 
        projection.

        :param symbols: For ``FUNDAMENTAL`` projection, the symbol for which to
                       get fundamentals. For other projections, a search term. 
                       See below for details.
        :param projection: Search mode, or ``FUNDAMENTAL`` for instrument 
                           fundamentals. See :class:`Instrument.Projection`.

        This method is a bit of a chimera because it supports both symbol 
        search and fundamentals lookup. The format and interpretation of the 
        ``symbol`` parameter differs according ot the value of the 
        ``projection`` parameter:

        .. list-table::
           :widths: 25 25 50
           :header-rows: 1

           * - ``projection`` value
             - Accepted values of ``symbol``
             - ``symbol`` interpretation
           * - ``SYMBOL_SEARCH``
             - String, or array of strings
             - Symbols for which to search results
           * - ``SYMBOL_REGEX``
             - Single string
             - Regular expression to match against symbols
           * - ``DESCRIPTION_SEARCH``
             - Single string
             - String to search for in symbol description
           * - ``DESCRIPTION_REGEX``
             - Single string
             - Regex to search for in symbol description
           * - ``SEARCH``
             - Single string
             - Regular expression to match against symbols
           * - ``FUNDAMENTAL``
             - String, or array of strings
             - Symbols for which to return fundamentals. Exact match.
        '''
        if isinstance(symbols, str):
            symbols = [symbols]

        projection = self.convert_enum(projection, self.Instrument.Projection)

        params = {
                'symbol': ','.join(symbols),
                'projection': projection,
        }

        return self._get_request('/marketdata/v1/instruments', params)


    def get_instrument_by_cusip(self, cusip):
        '''Get instrument information for a single instrument by CUSIP.

        :param cusip: String representing CUSIP of instrument for which to fetch 
                      data. Note leading zeroes must be preserved.
        '''
        if not isinstance(cusip, str):
            raise ValueError('cusip must be passed as str')

        return self._get_request(
                '/marketdata/v1/instruments/{}'.format(_path_segment(cusip)), {})
