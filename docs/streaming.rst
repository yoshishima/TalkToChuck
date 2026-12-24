.. highlight:: python
.. py:module:: schwab.streaming

.. _stream:


================
Streaming Client
================

A wrapper around the Schwab streaming data API.  This API is a websockets-based 
streaming API that provides to up-to-the-second data on market activity. Most 
impressively, it provides realtime data, including Level Two and time of sale 
data for major equities, options, and futures exchanges. 

Here's an example of how you can receive book snapshots of ``GOOG`` (note if you 
run this outside regular trading hours you may not see anything):

.. code-block:: python

  from schwab.auth import client_from_token_file
  from schwab.streaming import StreamClient

  import asyncio
  import json

  async def print_message(message):
      await asyncio.to_thread(lambda: print(json.dumps(message, indent=4)))

  async def read_stream():
      # Load an existing token without blocking the event loop.
      client = await asyncio.to_thread(
          client_from_token_file, '/path/to/token.json',
          'YOUR_API_KEY', 'YOUR_APP_SECRET', asyncio=True)
      async with client:
          stream = StreamClient(client, sequential_handler_services={'NASDAQ_BOOK'})
          stream.add_nasdaq_book_handler(print_message)
          await stream.login()
          try:
              await stream.nasdaq_book_subs(['GOOG'])
              while True:
                  await stream.handle_message()
          finally:
              await stream.logout()

  asyncio.run(read_stream())

The streaming connection is configured from the ``streamerInfo`` returned by
Schwab's user-preferences endpoint; it cannot be scoped by passing an account
number. The legacy ``account_id`` constructor argument is deprecated and has no
effect.


++++++++++++
Use Overview
++++++++++++

The example above demonstrates the end-to-end workflow for using ``schwab.stream``. 
There's more in there than meets the eye, so let's dive into the details.


----------
Logging In
----------

Before we can perform any stream operations, the client must be logged in to the 
stream. Unlike the HTTP client, in which every request is authenticated using a 
token, this client sends unauthenticated requests and instead authenticates the 
entire stream. As a result, this login process is distinct from the token 
generation step that's used in the HTTP client.

Stream login is accomplished simply by calling :meth:`StreamClient.login()`. Once
this happens successfully, all stream operations can be performed. Attemping to
perform operations that require login before this function is called raises an
exception.

Login retrieves user preferences through the supplied HTTP client. Prefer an
async HTTP client. The synchronous Schwab client now performs this lookup in a
worker thread by default. Its token callbacks must be thread-safe. Set
``offload_sync_preferences=False`` for thread-affine callbacks, accepting that
the lookup blocks the event loop, or ``True`` to offload a custom synchronous
client. Cancellation cannot stop an already running worker thread.

The default ``response_timeout=30`` bounds the stream command, including time
waiting for service and send locks, writing the request and receiving the
reply. Chunks of a subscription share a deadline. Replay starts a fresh budget
per service. Login uses separate budgets for the login lock, HTTP preferences,
WebSocket connection and LOGIN command. ``send_timeout`` optionally sets a
shorter timeout for the write alone. An interrupted write retires the socket.
A timed-out acknowledgement leaves the server's state uncertain. A quiet
``handle_message()`` has no automatic idle deadline.

.. automethod:: schwab.streaming.StreamClient.login

Incoming WebSocket messages default to a maximum of 4 MiB. Override this limit
using, for example, ``await stream.login(websocket_connect_args={'max_size':
8 * 1024 * 1024})``. A larger limit can increase memory use; ``None`` disables
the limit. The limit applies to a complete message, including fragmented ones.


-----------
Logging Out
-----------

For a clean exit, it's recommended to log out of the stream when you're done.

.. automethod:: schwab.streaming.StreamClient.logout


----------------------
Subscribing to Streams
----------------------

These functions have names that follow the pattern ``SERVICE_NAME_subs``. These 
functions send a request to enable streaming data for a particular data stream. 
Calls on the same service are serialized; calls on different services may run
concurrently on the client's event loop. The client is not thread safe.

When subscriptions are called multiple times on the same stream, the results 
vary. What's more, these results aren't documented in the official 
documentation. As a result, it's recommended not to call a subscription function 
more than once for any given stream.

Some services, notably :ref:`equity_charts` and :ref:`futures_charts`, 
offer ``SERVICE_NAME_add`` functions which can be used to add symbols to the 
stream after the subscription has been created. For others, calling the 
subscription methods again seems to clear the old subscription and create a new 
one. Note this behavior is not officially documented, so this interpretation may 
be incorrect.


----------------------
Add symbols to Streams
----------------------

These functions have names that follow the pattern ``SERVICE_NAME_add``.
These functions send a request to add to the list of subscribed symbols for a
particular data stream.

For level-one services, omitting ``fields`` reuses the fields from the last
acknowledged ``SUBS`` or ``VIEW`` for that service. If there is no such request,
all fields are requested. Pass ``fields`` explicitly to select a different set.
Schwab's treatment of different field sets for the same service is not verified
here; a ``VIEW`` of only some symbols still sets the default for later ``ADD``
requests on that service. Use consistent fields if your application depends on
uniform updates.

Symbol lists must be nonempty. Duplicate symbols are removed, and large lists
are split into requests of at most 500 symbols by default. Set the positive
``max_symbols_per_request`` constructor argument to change this client-side
limit. A split subscription sends ``SUBS`` followed by ``ADD`` requests; if a
later request fails, earlier acknowledged chunks remain subscribed.


-------------------------
Un-Subscribing to Streams
-------------------------

These functions have names that follow the pattern ``SERVICE_NAME_unsubs``.
These functions send a request to disable the symbols of a streaming data for a
particular data stream. When unsubscribing to services with symbols, symbols which
were not explicitly unsubscribed remain subscribed.

The client tracks successfully acknowledged subscriptions and removals,
including replies received immediately before the connection closes. After
an unexpected disconnect, call ``login()`` and then ``resubscribe()`` to replay
that state. This does not reconnect automatically or recover data missed while
disconnected. A timeout or cancellation can leave server state uncertain even
though no acknowledgement was recorded; reconcile application state as needed.
Restoration failures leave the registry available for retry.

``await stream.view(service, symbols, fields=fields)`` sends ``VIEW`` for a
level-one service and records acknowledged field changes for restoration.
``await stream.send_requests(requests)`` sends multiple low-level request
objects in one message; each object contains ``service``, ``command`` and
``parameters``. Low-level requests do not update the subscription registry, so
applications using them for subscription changes must manage restoration. A
batch can partially succeed; its acknowledgements are validated individually.


--------------------
Registering Handlers
--------------------

By themselves, the subscription functions outlined above do nothing except cause 
messages to be sent to the client. The ``add_SERVICE_NAME_handler`` functions 
register functions that will receive these messages when they arrive. When 
messages arrive, these handlers will be called serially. There is no limit to 
the number of handlers that can be registered to a service.


.. _registering_handlers:

-----------------
Handling Messages
-----------------

Once the stream client is properly logged in, subscribed to streams, and has 
handlers registered, we can start handling messages. This is done simply by 
awaiting on the ``handle_message()`` function. This function reads a single 
message and dispatches it to the appropriate handler or handlers.

If a message is received for which no handler is registered, that message is 
ignored.

Each handler receives its own copy of the message, including nested content.
While relabeling a large book, the stream client yields periodically as it
copies price levels and exchange entries. Handlers receive the complete book.
Changes made by one handler do not affect other handlers. Messages decoded by
the default decoder are copied with a fast copier for plain JSON data. Values
of other types produced by a custom decoder, such as ``Decimal`` or
``OrderedDict``, are copied with :func:`copy.deepcopy`. Objects that a custom
decoder shares between several places in one message become separate copies.

Applications that treat handler messages as read-only may pass
``copy_messages=False`` to share each relabeled message between handlers and
avoid per-handler copies. Mutating a shared message can affect other handlers
and a dispatch resumed after cancellation. The default preserves isolation.

Asynchronous handlers run in background tasks. The shared pool allows
``max_pending_handler_tasks=100`` by default. Account and administrative
services have dedicated capacity outside that pool. The default
``handler_limits={'ACCT_ACTIVITY': 8, 'ADMIN': 2}`` reserves those slots.
Pass a different mapping of wire service names to positive integers to
replace the defaults, or an empty mapping to share all slots. The
``pending_handler_counts()`` method reports pending work by service. Each
invocation counts separately, even when several return the same future.

Use ``sequential_handler_services={'ACCT_ACTIVITY'}`` to run coroutine
handlers for a service in dispatch order. Handlers that start their own
tasks before returning can perform work before acquiring the service lock.
When a sequential or dedicated service fills its slots, the remaining handlers
for the current event and subsequent events wait in a FIFO queue so other
services can continue. Together these queues have the same count and byte
limits as the incoming message buffer, with a separate budget. Overflow
closes the stream. Shared, nonsequential services
apply backpressure directly to the consumer. Keep one consumption loop.

Handlers should finish promptly. Optional ``handler_timeout`` limits each
awaitable in seconds, including time waiting for a sequential lock.
The default is ``None``. Synchronous handlers and the synchronous
``on_handler_error(exception)`` callback run on the event loop unless
``offload_sync_handlers=True``. Only enable offloading for thread-safe
callbacks. Cancellation cannot stop a running thread. Give blocking I/O its
own timeout. Handler exceptions are logged and reported through the callback.

The reader yields periodically during bursts and when estimating the size of
large queued messages. JSON decoding and individual copies can still take
time. The stream client sends log output to a worker thread by default.
Set ``offload_logging=False`` for synchronous delivery. Offloaded logs and
offloaded error callbacks share a queue of 64 pending items. Under sustained
overload the oldest item is discarded. Inspect ``dropped_diagnostics`` and
use ``await stream.flush_diagnostics()`` to finish delivery before removing
a log sink. Market-data DEBUG records include a count by default. Use
``log_stream_payloads=True`` for redacted payloads. Diagnostic logs omit
account-activity content.

After a cancelled capacity wait, the next ``handle_message()`` resumes at
the next uncalled handler. Restored messages precede newer queued messages.
Concurrent consumers serialize delivery. Logout, reconnect and unexpected
closure interrupt pending consumers and commands with
``schwab.streaming.StreamClosedError``. An explicit consumer cancellation
still raises ``asyncio.CancelledError``. Log in again after closure.

Logout and reconnect cancel pending handlers and begin closing the socket
immediately. Cleanup has a separate ``shutdown_timeout`` of 5 seconds by
default. Handlers should release resources and propagate cancellation.
A handler that initiates logout is allowed to finish. Asynchronous handlers
can finish in any order unless their service uses sequential dispatch.


Handler registrations survive ``logout()`` and ``login()``. Adding the same
callable to the same service again has no effect, including repeated access to
a bound method. Separate callable instances are distinct handlers, even when
they compare equal.
Use ``clear_handlers()`` to remove all registrations, or
``clear_handlers('ACCT_ACTIVITY')`` to clear one wire service. Clearing affects
future dispatch snapshots; it does not cancel running handlers or change a
message whose dispatch has already started.

.. automethod:: schwab.streaming.StreamClient.clear_handlers

Handlers should take a single argument representing the stream message received:

.. code-block:: python

  import json

  def sample_handler(msg):
      print(json.dumps(msg, indent=4))


.. _stream_notifications:

--------------------
Stream Notifications
--------------------

Besides heartbeats, Schwab can send notifications that are not tied to a
subscription, for example to say that it has stopped streaming. The client logs
each one at ``WARNING`` on the ``schwab.streaming`` logger as soon as it is
received. A notification can precede a disconnect, and logging it on receipt
keeps it from being lost if the connection closes before ``handle_message()``
dispatches it. Heartbeats are not logged.

To act on ``ADMIN`` notifications, register a handler. It receives each entry
unchanged, as Schwab sent it.

.. automethod:: schwab.streaming.StreamClient.add_admin_handler


---------------------
Data Field Relabeling
---------------------

Under the hood, this API returns JSON objects with numerical key representing
labels: 

.. code-block:: python

  {
    "service": "CHART_EQUITY",
    "timestamp": 1715908546054,
    "command": "SUBS",
    "content": [{
          "seq": 0,
          "key": "MSFT",
          "1": 421.65,
          "2": 421.79,
          "3": 421.65,
          "4": 421.755,
          "5": 26.0,
          "6": 779,
          "7": 1715903940000,
          "8": 19859
      }]
  }

These labels are tricky to decode, and require a knowledge of the documentation 
to decode properly. ``schwab-api`` makes your life easier by doing this decoding 
for you, replacing numerical labels with strings proposed by the community For 
instance, the message above would be relabeled as:

The equity chart mapping follows the current API reference: fields 1–5 are
open, high, low, close, and volume, and field 6 is sequence. Earlier versions
of this client used field 1 for sequence and fields 2–6 for OHLCV; consumers
using raw field numbers or comparing historical data should account for that
change.

.. code-block:: python

  {
    "service": "CHART_EQUITY",
    "timestamp": 1715908546054,
    "command": "SUBS",
    "content": [{
          "seq": 0,
          "key": "MSFT",
          "SEQUENCE": 779,
          "OPEN_PRICE": 421.65,
          "HIGH_PRICE": 421.79,
          "LOW_PRICE": 421.65,
          "CLOSE_PRICE": 421.755,
          "VOLUME": 26.0,
          "CHART_TIME_MILLIS": 1715903940000,
          "CHART_DAY": 19859
      }]
  }

This documentation describes the various fields and their numerical values. You 
can find them by investigating the various enum classes ending in ``***Fields``.

Some streams, such as the ones described in :ref:`level_one`, allow you to
specify a subset of fields to be returned. Subscription handlers for these
services take a list of the appropriate field enums the extra ``fields``
parameter. If nothing is passed to this parameter, all supported fields are
requested. An empty list raises ``ValueError``; pass ``None`` to request all
fields. Duplicate fields are requested once.


---------------
Stream Statuses
---------------

Schwab's streaming functionality is very similar to that of the former 
TDAmeritrade. So similar, in fact, that this module is largely a direct 
adaptation of the implementation developed for the older `tda-api library
<https://tda-api.readthedocs.io/en/latest/streaming.html>`__. 

As a result of this nearly direct copy-pasting, some streams may have been 
carried over which don't actually work. What's more, some streams *never* 
worked, even in ``tda-api``, but were only implemented because some old, 
now-defunct documentation referred to them.

The community is in the process of making sense of this new world. You are 
encouraged to try and use this streaming library and report what you find back 
to our `Discord server <https://discord.gg/BEr6y6Xqyv>`__. We'll be updating 
this page as we discover new things.

The following streams are confirmed working:
 * :ref:`charts`
 * :ref:`level_one`
 * :ref:`level_two`
 * :ref:`screener`
 * :ref:`account_activity`


.. _charts:

++++++++++++
OHLCV Charts
++++++++++++

These streams summarize trading activity on a minute-by-minute basis for 
equities and futures, providing OHLCV (Open/High/Low/Close/Volume) data.


.. _equity_charts:

-------------
Equity Charts
-------------

Minute-by-minute OHLCV data for equities.

.. automethod:: schwab.streaming::StreamClient.chart_equity_subs
.. automethod:: schwab.streaming::StreamClient.chart_equity_unsubs
.. automethod:: schwab.streaming::StreamClient.chart_equity_add
.. automethod:: schwab.streaming::StreamClient.add_chart_equity_handler
.. autoclass:: schwab.streaming::StreamClient.ChartEquityFields
  :members:
  :undoc-members:


.. _futures_charts:

--------------
Futures Charts
--------------

Minute-by-minute OHLCV data for futures.

.. automethod:: schwab.streaming::StreamClient.chart_futures_subs
.. automethod:: schwab.streaming::StreamClient.chart_futures_unsubs
.. automethod:: schwab.streaming::StreamClient.chart_futures_add
.. automethod:: schwab.streaming::StreamClient.add_chart_futures_handler
.. autoclass:: schwab.streaming::StreamClient.ChartFuturesFields
  :members:
  :undoc-members:


.. _level_one:

++++++++++++++++
Level One Quotes
++++++++++++++++

Level one quotes provide an up-to-date view of bid/ask/volume data. In 
particular they list the best available bid and ask prices, together with the 
requested volume of each. They are updated live as market conditions change.


.. _level_one_quotes_stream:

---------------
Equities Quotes
---------------

Level one quotes for equities traded on NYSE, AMEX, and PACIFIC.

.. automethod:: schwab.streaming::StreamClient.level_one_equity_subs
.. automethod:: schwab.streaming::StreamClient.level_one_equity_unsubs
.. automethod:: schwab.streaming::StreamClient.level_one_equity_add
.. automethod:: schwab.streaming::StreamClient.add_level_one_equity_handler
.. autoclass:: schwab.streaming::StreamClient.LevelOneEquityFields
  :members:
  :undoc-members:


.. _level_one_option_stream:

--------------
Options Quotes
--------------

Level one quotes for options. Note you can use 
:meth:`Client.get_option_chain() <schwab.client.Client.get_option_chain>` to fetch
available option symbols.

.. automethod:: schwab.streaming::StreamClient.level_one_option_subs
.. automethod:: schwab.streaming::StreamClient.level_one_option_unsubs
.. automethod:: schwab.streaming::StreamClient.level_one_option_add
.. automethod:: schwab.streaming::StreamClient.add_level_one_option_handler
.. autoclass:: schwab.streaming::StreamClient.LevelOneOptionFields
  :members:
  :undoc-members:


.. _level_one_futures_stream:

--------------
Futures Quotes
--------------

Level one quotes for futures.

.. automethod:: schwab.streaming::StreamClient.level_one_futures_subs
.. automethod:: schwab.streaming::StreamClient.level_one_futures_unsubs
.. automethod:: schwab.streaming::StreamClient.level_one_futures_add
.. automethod:: schwab.streaming::StreamClient.add_level_one_futures_handler
.. autoclass:: schwab.streaming::StreamClient.LevelOneFuturesFields
  :members:
  :undoc-members:


.. _level_one_futures_options_stream:

----------------------
Futures Options Quotes
----------------------

Level one quotes for futures options.

.. automethod:: schwab.streaming::StreamClient.level_one_futures_options_subs
.. automethod:: schwab.streaming::StreamClient.level_one_futures_options_unsubs
.. automethod:: schwab.streaming::StreamClient.level_one_futures_options_add
.. automethod:: schwab.streaming::StreamClient.add_level_one_futures_options_handler
.. autoclass:: schwab.streaming::StreamClient.LevelOneFuturesOptionsFields
  :members:
  :undoc-members:


.. _level_one_forex_stream:

------------
Forex Quotes
------------

Level one quotes for foreign exchange pairs.

.. automethod:: schwab.streaming::StreamClient.level_one_forex_subs
.. automethod:: schwab.streaming::StreamClient.level_one_forex_unsubs
.. automethod:: schwab.streaming::StreamClient.level_one_forex_add
.. automethod:: schwab.streaming::StreamClient.add_level_one_forex_handler
.. autoclass:: schwab.streaming::StreamClient.LevelOneForexFields
  :members:
  :undoc-members:


.. _level_two:

++++++++++++++++++++
Level Two Order Book 
++++++++++++++++++++

Level two streams provide a view on continuous order books of various securities.
The level two order book describes the current bids and asks on the market, and 
these streams provide snapshots of that state.

Due to the lack of official documentation, these streams are largely reverse 
engineered.  While the labeled data represents a best effort attempt to
interpret stream fields, it's possible that something is wrong or incorrectly
labeled.

The documentation lists more book types than are implemented here. In 
particular, it also lists ``FOREX_BOOK``, ``FUTURES_BOOK``, and
``FUTURES_OPTIONS_BOOK`` as accessible streams. All experimentation has resulted 
in these streams refusing to connect, typically returning errors about 
unavailable services. Due to this behavior and the lack of official 
documentation for book streams generally, ``schwab-api`` assumes these streams are not
actually implemented, and so excludes them. If you have any insight into using
them, please `let us know <https://github.com/alexgolec/schwab-api/issues>`__.


-------------------------------------
Equities Order Books: NYSE and NASDAQ
-------------------------------------

``schwab-api`` supports level two data for NYSE and NASDAQ, which are the two major 
exchanges dealing in equities, ETFs, etc. Stocks are typically listed on one or 
the other, and it is useful to learn about the differences between them:

 * `"The NYSE and NASDAQ: How They Work" on Investopedia
   <https://www.investopedia.com/articles/basics/03/103103.asp>`__
 * `"Here's the difference between the NASDAQ and NYSE" on Business Insider
   <https://www.businessinsider.com/
   heres-the-difference-between-the-nasdaq-and-nyse-2017-7>`__
 * `"Can Stocks Be Traded on More Than One Exchange?" on Investopedia
   <https://www.investopedia.com/ask/answers/05/stockmultipleexchanges.asp>`__

You can identify on which exchange a symbol is listed by using
:meth:`Client.search_instruments() <schwab.client.Client.search_instruments>`:

.. code-block:: python

  r = c.search_instruments(['GOOG'], projection=c.Instrument.Projection.FUNDAMENTAL)
  assert r.status_code == httpx.codes.OK, r.raise_for_status()
  print(r.json()['GOOG']['exchange'])  # Outputs NASDAQ

However, many symbols have order books available on these streams even though 
this API call returns neither NYSE nor NASDAQ. The only sure-fire way to find out
whether the order book is available is to attempt to subscribe and see what 
happens.

Note to preserve equivalence with what little documentation there is, the NYSE
book is called "listed." Testing indicates this stream corresponds to the NYSE
book, but if you find any behavior that suggests otherwise please
`let us know <https://github.com/alexgolec/schwab-api/issues>`__.

For each market-maker entry, field 2 is exposed as ``QUOTE_TIME_MILLIS``.
Earlier versions labeled this field ``SEQUENCE``. The old enum name remains an
alias, but handler output uses the new name for both bids and asks.

.. automethod:: schwab.streaming::StreamClient.nyse_book_subs
.. automethod:: schwab.streaming::StreamClient.nyse_book_unsubs
.. automethod:: schwab.streaming::StreamClient.nyse_book_add
.. automethod:: schwab.streaming::StreamClient.add_nyse_book_handler

.. automethod:: schwab.streaming::StreamClient.nasdaq_book_subs
.. automethod:: schwab.streaming::StreamClient.nasdaq_book_unsubs
.. automethod:: schwab.streaming::StreamClient.nasdaq_book_add
.. automethod:: schwab.streaming::StreamClient.add_nasdaq_book_handler


------------------
Options Order Book
------------------

This stream provides the order book for options. It's not entirely clear what 
exchange it aggregates from, but it's been tested to work and deliver data. The 
leading hypothesis is that it is the order book for the 
`Chicago Board of Exchange <https://www.cboe.com/us/options>`__ options 
exchanges, although this is an admittedly an uneducated guess.

.. automethod:: schwab.streaming::StreamClient.options_book_subs
.. automethod:: schwab.streaming::StreamClient.options_book_unsubs
.. automethod:: schwab.streaming::StreamClient.options_book_add
.. automethod:: schwab.streaming::StreamClient.add_options_book_handler


.. _screener:

++++++++
Screener
++++++++

Top 10 advances and decliners by volume, trades, percent change and average percent
volume.

Symbols in upper case and separated by commas.

(PREFIX)_(SORTFIELD)_(FREQUENCY) where PREFIX is:
 * Indices: $COMPX, $DJI, $SPX, INDEX_ALL
 * Exchanges: NYSE, NASDAQ, OTCBB, EQUITY_ALL
 * Option: OPTION_PUT, OPTION_CALL, OPTION_ALL

and sortField is:
 * VOLUME, TRADES, PERCENT_CHANGE_UP, PERCENT_CHANGE_DOWN, AVERAGE_PERCENT_VOLUME

and frequency is:
 * 0, 1, 5, 10, 30, 60 minutes (0 is for all day)

For example, ``$SPX_VOLUME_5`` requests the five-minute volume screener for
the S&P 500. Pass the complete key to the subscription method, not an
individual security symbol.

Both the equity and option screener streams use a common set of fields:

.. autoclass:: schwab.streaming::StreamClient.ScreenerFields
  :members:
  :undoc-members:


---------------
Screener Equity
---------------

.. automethod:: schwab.streaming::StreamClient.screener_equity_subs
.. automethod:: schwab.streaming::StreamClient.screener_equity_unsubs
.. automethod:: schwab.streaming::StreamClient.screener_equity_add
.. automethod:: schwab.streaming::StreamClient.add_screener_equity_handler


---------------
Screener Option
---------------

.. automethod:: schwab.streaming::StreamClient.screener_option_subs
.. automethod:: schwab.streaming::StreamClient.screener_option_unsubs
.. automethod:: schwab.streaming::StreamClient.screener_option_add
.. automethod:: schwab.streaming::StreamClient.add_screener_option_handler


.. _account_activity:

++++++++++++++++
Account Activity
++++++++++++++++

.. automethod:: schwab.streaming::StreamClient.account_activity_sub
.. automethod:: schwab.streaming::StreamClient.account_activity_unsubs
.. automethod:: schwab.streaming::StreamClient.add_account_activity_handler
.. autoclass:: schwab.streaming::StreamClient.AccountActivityFields
  :members:
  :undoc-members:


++++++++++++++++++++++++++++++++++++
Malformed messages and buffer limits
++++++++++++++++++++++++++++++++++++

Invalid JSON and invalid top-level stream envelopes are delivered as
``UnparsableMessage`` by ``handle_message()`` in message order. Response IDs
must be nonnegative integers or strings of ASCII digits. Response codes must
be integers. Boolean values are invalid in both fields. The exception's
``raw_msg`` attribute retains the original frame for diagnostics and may contain
sensitive data; the exception message does not include the frame. Malformed
messages do not fail pending subscription acknowledgements; the reader continues
processing the connection. A request with no valid acknowledgement still times
out according to ``response_timeout``. Data and notification entries without a
valid service are logged and skipped individually. Any exception raised by a
custom :class:`~schwab.streaming.StreamJsonDecoder` is reported the same way,
as ``UnparsableMessage`` with the original exception as its cause. Book
entries with missing or partial price levels are delivered with the parts that
are present relabeled.

``response_timeout`` must be ``None`` (wait indefinitely) or a positive, finite
number of seconds.

``StreamClient(max_pending_messages=1000)`` limits queued incoming messages,
including parse-error markers, while acknowledgements are outstanding. The
count limit and the byte limit must be positive integers.
``max_pending_message_bytes`` defaults to 32 MiB and limits the estimated size
of queued decoded objects, including keys and values. Parse errors are charged
for their raw payload. Custom decoder objects contribute their shallow size.
Pure acknowledgements are accepted when the queue is exactly full. A mixed
frame must fit its data and notifications before any reply succeeds, even
when a consumer is waiting for the next message.
If another message would exceed the limit, pending callers receive
``StreamBufferOverflowError`` (a ``StreamClosedError``), the connection closes,
and buffered messages are discarded. Reconnect, resubscribe, and reconcile
application state after this error. A message already being dispatched is
additional to this limit and may be restored to the queue on cancellation.
