import argparse
import datetime
import httpx2 as httpx

from schwab.auth import client_from_token_file
from schwab.contrib.orders import (
    UnrepeatableOrderError, construct_repeat_order, code_for_builder)
from schwab.scripts import APP_SECRET_ENV_VAR, resolve_app_secret

_HISTORY_RESULT_LIMIT = 3000


def _latest_order(orders):
    if not isinstance(orders, list) or not orders:
        raise ValueError('orders must be a nonempty list')
    if len(orders) == 1:
        if not isinstance(orders[0], dict) or 'orderId' not in orders[0]:
            raise ValueError('order ID is missing')
        return orders[0]

    def sort_key(order):
        try:
            timestamp = datetime.datetime.fromisoformat(order['enteredTime'])
            order_id = int(order['orderId'])
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ValueError('order timestamp or ID is invalid') from None
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError('order timestamp must include a timezone')
        return timestamp, order_id

    return max(orders, key=sort_key)


def latest_order_main(sys_args):
    parser = argparse.ArgumentParser(
            description='Utilities for generating code from historical orders')

    required = parser.add_argument_group('required arguments')
    required.add_argument(
            '--token_file', required=True, help='Path to token file')
    required.add_argument('--api_key', required=True)
    parser.add_argument(
            '--app_secret',
            help='App secret. Prefer the {} environment variable or the '
                 'interactive prompt: command-line arguments are visible in '
                 'process listings and shell history.'.format(
                     APP_SECRET_ENV_VAR))

    account_spec_group = parser.add_mutually_exclusive_group()
    account_spec_group.add_argument('--account_id', type=str,
            help='Restrict lookups to a specific account ID')

    account_spec_group.add_argument('--account_hash', type=str,
            help='Restrict lookups to the account with the specified hash')

    args = parser.parse_args(args=sys_args)
    client = client_from_token_file(
            args.token_file, args.api_key, resolve_app_secret(args.app_secret))
    with client:
        return _print_latest_order(client, args)


def _print_latest_order(client, args):
    # If the account ID is specified, find the corresponding account hash
    if args.account_id is not None:
        r = client.get_account_numbers()
        if r.status_code != httpx.codes.OK:
            print('Failed to fetch account numbers: HTTP {}'.format(
                    r.status_code))
            return -1

        for val in r.json():
            if val['accountNumber'] == args.account_id:
                account_hash = val['hashValue']
                break
        else:
            print('Failed to find account hash for account ID.')
            return -1
    else:
        account_hash = args.account_hash


    if account_hash is not None:
        response = client.get_orders_for_account(account_hash, max_results=_HISTORY_RESULT_LIMIT)
    else:
        response = client.get_orders_for_all_linked_accounts(max_results=_HISTORY_RESULT_LIMIT)
    if response.status_code != httpx.codes.OK:
        print('Returned HTTP status code {} fetching order history.'.format(response.status_code))
        return -1
    try:
        orders = response.json()
    except ValueError:
        print('Order history response contained invalid JSON.')
        return -1
    if isinstance(orders, dict) and ('error' in orders or 'errors' in orders):
        error = orders.get('errors', orders.get('error'))
        print('Schwab returned error: "{}"'.format(error))
        return -1
    if not isinstance(orders, list):
        print('Expected a list of orders in the order history response.')
        return -1

    # Construct and emit order code
    if orders:
        try:
            order = _latest_order(orders)
        except ValueError:
            print('Unable to determine the most recent order from its timestamp.')
            return -1
        if len(orders) >= _HISTORY_RESULT_LIMIT:
            print('# Warning: order history reached the requested result limit. '
                  'This is the latest order among the returned rows.')

        # XXX: If necessary, warn about the jank around destinations
        emit_destination_warning_newline = False
        if ('requestedDestination' in order
                and order['requestedDestination'] != 'AUTO'):
            print(('# Warning: This order contains a non-"AUTO" value of ' +
                   '"requestedDestination" ("{}").').format(
                       order['requestedDestination']))
            print('#          This parameter appears to be broken in ' +
                  'the API, so it is omitted in this generated code.')
            emit_destination_warning_newline = True
        if ('destinationLinkName' in order
                and order['destinationLinkName'] != 'AutoRoute'):
            print(('# Warning: This order contains a non-"AutoRoute" value of ' +
                   '"destinationLinkName" ("{}").').format(
                           order['destinationLinkName']))
            print('#          This value is preserved in the generated code. ' +
                  'Verify it before submitting the order.')
            emit_destination_warning_newline = True
        if emit_destination_warning_newline:
            print()

        try:
            code = code_for_builder(construct_repeat_order(order))
        except UnrepeatableOrderError as e:
            print('Cannot generate code for order {}: {}'.format(
                order['orderId'], e))
            return -1
        print('# Order ID', order['orderId'])
        print(code)
    else:
        print('No recent orders found')

    return 0
