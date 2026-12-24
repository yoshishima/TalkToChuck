import contextlib
import io
import unittest
from unittest.mock import patch

import httpx2

from schwab.contrib.orders import UnrepeatableOrderError, construct_repeat_order
from schwab.scripts.orders_codegen import latest_order_main


class RepeatOrderErrorsTest(unittest.TestCase):
    def test_stop_limit_requires_both_fixed_prices_or_explicit_links(self):
        order = {'orderStrategyType': 'SINGLE', 'orderType': 'STOP_LIMIT', 'price': 15}
        with self.assertRaisesRegex(UnrepeatableOrderError, 'without stopPrice'):
            construct_repeat_order(order)
        order.update(stopPriceLinkBasis='BID', stopPriceLinkType='VALUE', stopPriceOffset=1)
        self.assertEqual(construct_repeat_order(order).build(), order)
        del order['price']
        with self.assertRaisesRegex(UnrepeatableOrderError, 'without price'):
            construct_repeat_order(order)

    def assert_cli_refuses(self, order, reason):
        with patch('schwab.scripts.orders_codegen.client_from_token_file') as client:
            client.return_value.get_orders_for_all_linked_accounts.return_value = (
                httpx2.Response(200, json=[order]))
            with contextlib.redirect_stdout(io.StringIO()) as output:
                result = latest_order_main(['--token_file', 'unused', '--api_key', 'synthetic',
                                            '--app_secret', 'synthetic'])
        self.assertNotEqual(result, 0)
        self.assertIn(reason, output.getvalue())
        self.assertNotIn('OrderBuilder()', output.getvalue())

    def test_cli_refuses_unpriced_child(self):
        for order_type in ('STOP', 'NET_DEBIT', 'NET_CREDIT'):
            with self.subTest(order_type=order_type):
                order = {'orderId': 7, 'orderStrategyType': 'TRIGGER',
                         'childOrderStrategies': [
                             {'orderStrategyType': 'SINGLE', 'orderType': order_type}]}
                self.assert_cli_refuses(order, 'order.childOrderStrategies[0]')

    def test_spreads_require_a_price_or_explicit_link(self):
        for order_type in ('NET_DEBIT', 'NET_CREDIT'):
            order = {'orderStrategyType': 'SINGLE', 'orderType': order_type}
            for missing in ({}, {'price': None}, {'price': ''}, {'price': '  '},
                            {'priceLinkBasis': 'MANUAL', 'priceLinkType': 'VALUE'}):
                with self.subTest(order_type=order_type, missing=missing):
                    with self.assertRaisesRegex(UnrepeatableOrderError, 'without price'):
                        construct_repeat_order(order | missing)
            for price in ({'price': 1.25},
                          {'priceLinkBasis': 'BID', 'priceLinkType': 'VALUE'}):
                self.assertEqual(order | price, construct_repeat_order(order | price).build())
        zero = {'orderStrategyType': 'SINGLE', 'orderType': 'NET_ZERO'}
        self.assertEqual(zero, construct_repeat_order(zero).build())

    def test_malformed_leg_collections_are_refused(self):
        for legs in (None, {}, 1, 'invalid'):
            order = {'orderStrategyType': 'SINGLE', 'orderLegCollection': legs}
            with self.subTest(legs=legs):
                with self.assertRaisesRegex(UnrepeatableOrderError, 'orderLegCollection'):
                    construct_repeat_order(order)

    def test_malformed_nested_legs_identify_the_leg_and_field(self):
        valid = {'orderLegType': 'EQUITY', 'instruction': 'BUY', 'quantity': 1,
                 'instrument': {'assetType': 'EQUITY', 'symbol': 'SYNTH'}}
        cases = [(None, 'dictionaries'), (valid | {'instrument': None}, 'instrument'),
                 (valid | {'instrument': {}}, 'instrument.symbol'),
                 (valid | {'instrument': {'assetType': 'OPTION', 'symbol': 'SYNTH'}},
                  'instrument.assetType'),
                 (valid | {'quantity': 0}, 'quantity')]
        for field in valid:
            malformed = valid.copy()
            del malformed[field]
            cases.append((malformed, field))
        for leg, reason in cases:
            child = {'orderStrategyType': 'SINGLE', 'orderLegCollection': [valid, leg]}
            order = {'orderId': 7, 'orderStrategyType': 'TRIGGER',
                     'childOrderStrategies': [child]}
            with self.subTest(leg=leg):
                with self.assertRaises(UnrepeatableOrderError) as raised:
                    construct_repeat_order(order)
                message = str(raised.exception)
                self.assertIn('order.childOrderStrategies[0].orderLegCollection[1]', message)
                self.assertIn(reason, message)
                self.assert_cli_refuses(order, message)

    def test_invalid_builder_values_are_unrepeatable(self):
        for field, value in [('activationPrice', 0.0),
                             ('stopPriceOffset', None), ('quantity', 0)]:
            with self.subTest(field=field), self.assertRaises(UnrepeatableOrderError):
                construct_repeat_order({'orderStrategyType': 'SINGLE', field: value})

    def test_cli_reports_setter_validation_error(self):
        order = {'orderStrategyType': 'SINGLE', 'quantity': 0, 'orderId': 1,
                 'enteredTime': '2024-01-02T03:04:05+0000'}
        with patch('schwab.scripts.orders_codegen.client_from_token_file') as client:
            client.return_value.get_orders_for_all_linked_accounts.return_value = (
                httpx2.Response(200, json=[order]))
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                result = latest_order_main([
                    '--token_file', 'token.json', '--api_key', 'synthetic',
                    '--app_secret', 'synthetic'])
        self.assertEqual(-1, result)
        self.assertIn('Cannot generate code for order 1', output.getvalue())
