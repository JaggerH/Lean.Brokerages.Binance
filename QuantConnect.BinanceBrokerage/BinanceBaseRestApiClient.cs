/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Orders.Fees;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Order = QuantConnect.Orders.Order;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance REST API base implementation
    /// </summary>
    public abstract class BinanceBaseRestApiClient : IDisposable
    {
        private readonly ISecurityProvider _securityProvider;
        private readonly IRestClient _restClient;
        private readonly object _listenKeyLocker = new();

        /// <summary>
        /// The rate limiter used to control the frequency of REST API requests.
        /// </summary>
        private readonly RateGate _restRateLimiter;

        /// <summary>
        /// Provides a cancellation mechanism for ongoing HTTP requests.
        /// Used to signal request termination when needed, such as during shutdown
        /// or when exceeding retry limits.
        /// </summary>
        private readonly CancellationTokenSource _cancellationToken = new();

        /// <summary>
        /// The symbol mapper instance
        /// </summary>
        protected ISymbolMapper SymbolMapper { get; }

        /// <summary>
        /// The Api prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected virtual string ApiPrefix { get; }

        /// <summary>
        /// The websocket prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected virtual string WsPrefix { get; }

        /// <summary>
        /// The user data stream endpoint
        /// </summary>
        protected virtual string UserDataStreamEndpoint => $"{WsPrefix}/userDataStream";

        /// <summary>
        /// Ticker Price Change Statistics Endpoint
        /// </summary>
        protected virtual string TickerPriceChangeStatisticsEndpoint => $"{ApiPrefix}/ticker/24hr";

        /// <summary>
        /// Account trade list endpoint, relative to <see cref="ApiPrefix"/>. Spot and margin call it
        /// <c>myTrades</c>; futures calls it <c>userTrades</c>.
        /// </summary>
        protected virtual string AccountTradesEndpoint => "myTrades";

        /// <summary>
        /// Longest <c>startTime</c>..<c>endTime</c> span this endpoint accepts on a single
        /// account-trades request. 24 hours is the SPOT cap; futures overrides it with 7 days.
        /// </summary>
        /// <remarks>
        /// EXCEEDING IT IS AN ERROR, so this must never be looser than the endpoint actually
        /// being called - futures answers a 30-day window with <c>-4165 Maximum time interval is
        /// 7 days</c>. Asking for LESS than allowed is always legal, which is why cross margin
        /// (whose cap is looser than spot's) is left on this 24-hour default rather than given its
        /// own value: the only cost is more requests, and the value that matters is the one that
        /// cannot be too large.
        /// </remarks>
        protected virtual TimeSpan MaxAccountTradesWindow => TimeSpan.FromHours(24);

        /// <summary>
        /// Whether this endpoint requires a <c>symbol</c> - i.e. whether the account can be asked
        /// "everything that filled between these two instants" in one call.
        /// </summary>
        /// <remarks>
        /// TRUE FOR SPOT AND MARGIN, FALSE FOR FUTURES, and the difference is measured, not assumed.
        /// Spot <c>/api/v3/myTrades</c> without a symbol answers
        /// <c>-1102 Mandatory parameter 'symbol' was not sent</c>. Futures
        /// <c>/fapi/v1/userTrades</c> and <c>/dapi/v1/userTrades</c> accept the call and return the
        /// whole account.
        ///
        /// An empty array on its own would NOT have settled that - "accepted and empty" and
        /// "silently ignored the missing parameter" look identical, which is the very conflation
        /// this reconciliation path exists to prevent. Two controls on fapi settled it: an invalid
        /// symbol is rejected (<c>-1121</c>), so the endpoint does validate its parameters; and a
        /// symbol-less request with a 30-day window is rejected for the WINDOW
        /// (<c>-4165 Maximum time interval is 7 days</c>), which proves the symbol-less query was
        /// parsed and executed rather than ignored.
        ///
        /// This matters beyond saving requests: when it is false there is no symbol list, so there
        /// is no fill this brokerage cannot see. See <c>BinanceBrokerage.GetExecutionHistory</c>.
        /// </remarks>
        protected internal virtual bool AccountTradesRequireSymbol => true;

        /// <summary>
        /// Maximum number of records Binance returns per account-trades page (spot / futures cap;
        /// cross margin caps at 500, which the paging loop discovers on its own).
        /// </summary>
        private const int AccountTradesPageSize = 1000;

        /// <summary>
        /// Hard stop on the paging loop. Only reachable if more than
        /// <see cref="AccountTradesPageSize"/> fills share a single millisecond, which would
        /// otherwise loop forever; see <see cref="GetAccountTrades"/>.
        /// </summary>
        private const int AccountTradesMaxPages = 200;

        /// <summary>
        /// Event that fires each time an order is filled
        /// </summary>
        public event EventHandler<BinanceOrderSubmitEventArgs> OrderSubmit;

        /// <summary>
        /// Event that fires each time an order is filled
        /// </summary>
        public event EventHandler<OrderEvent> OrderStatusChanged;

        /// <summary>
        /// Event that fires when an error is encountered in the brokerage
        /// </summary>
        public event EventHandler<BrokerageMessageEvent> Message;

        /// <summary>
        /// Key Header
        /// </summary>
        public readonly string KeyHeader = "X-MBX-APIKEY";

        /// <summary>
        /// The api secret
        /// </summary>
        protected string ApiSecret;

        /// <summary>
        /// The api key
        /// </summary>
        protected string ApiKey;

        /// <summary>
        /// Represents UserData Session listen key
        /// </summary>
        public string SessionId { get; private set; }

        /// <summary>
        /// Initializes a new instance of the <see cref="BinanceBaseRestApiClient"/> class.
        /// </summary>
        /// <param name="symbolMapper">The symbol mapper.</param>
        /// <param name="securityProvider">The holdings provider.</param>
        /// <param name="apiKey">The Binance API key.</param>
        /// <param name="apiSecret">The Binance API secret.</param>
        /// <param name="restApiUrl">The Binance REST API URL.</param>
        /// <param name="restRateLimiter">The rate limiter for REST API requests. Defaults to 10 requests per second if not provided.</param>
        public BinanceBaseRestApiClient(
            ISymbolMapper symbolMapper,
            ISecurityProvider securityProvider,
            string apiKey,
            string apiSecret,
            string restApiUrl,
            RateGate restRateLimiter)
        {
            SymbolMapper = symbolMapper;
            _securityProvider = securityProvider;
            _restClient = new RestClient(restApiUrl);
            ApiKey = apiKey;
            ApiSecret = apiSecret;
            _restRateLimiter = restRateLimiter;
        }

        /// <summary>
        /// Gets all open positions
        /// </summary>
        /// <returns>The list of all account holdings</returns>
        public virtual List<Holding> GetAccountHoldings()
        {
            return new List<Holding>();
        }

        /// <summary>
        /// Gets the total account cash balance for specified account type
        /// </summary>
        /// <returns></returns>
        public virtual BalanceEntry[] GetCashBalance()
        {
            return GetCashBalance(ApiPrefix);
        }

        /// <summary>
        /// Resolves the REST endpoint used to place an order for the given order type.
        /// </summary>
        /// <param name="orderType">The type of order being placed.</param>
        /// <returns>
        /// The endpoint path used for placing the order.
        /// </returns>
        protected virtual string ResolveOrderEndpoint(OrderType orderType)
        {
            return "order";
        }

        /// <summary>
        /// Gets the total account cash balance for specified account type
        /// </summary>
        /// <returns></returns>
        protected BalanceEntry[] GetCashBalance(string apiPrefix)
        {
            var request = new RestRequest($"{apiPrefix}/account", Method.GET);

            var response = ExecuteRestRequestWithSignature(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetCashBalance: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert
                .DeserializeObject<AccountInformation>(response.Content, CreateAccountConverter())
                .Balances
                .Where(s => s.Amount != 0 || s.Asset.Equals("BNFCR", StringComparison.InvariantCultureIgnoreCase))
                .ToArray();
        }

        /// <summary>
        /// Deserialize Binance account information
        /// </summary>
        /// <param name="content">API response content</param>
        /// <returns>Cash or Margin Account</returns>
        protected abstract JsonConverter CreateAccountConverter();

        /// <summary>
        /// Gets all orders not yet closed
        /// </summary>
        /// <returns></returns>
        public virtual IEnumerable<Messages.OpenOrder> GetOpenOrders()
        {
            return GetOpenOrders("openOrders");
        }

        protected IEnumerable<Messages.OpenOrder> GetOpenOrders(string endpoint)
        {
            var request = new RestRequest($"{ApiPrefix}/{endpoint}", Method.GET);

            var response = ExecuteRestRequestWithSignature(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetCashBalance: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<Messages.OpenOrder[]>(response.Content);
        }

        /// <summary>
        /// Whether this order type accepts a client-supplied order id on the endpoint
        /// <see cref="PlaceOrder"/> uses. False for order types that route through a different
        /// endpoint with a different key parameter (Futures algo/conditional orders use
        /// <c>clientAlgoId</c> on a separate <c>/algo</c> endpoint, not <c>newClientOrderId</c> —
        /// see the override in <see cref="BinanceFuturesRestApiClient"/>).
        /// </summary>
        /// <param name="orderType">The Lean order type being placed.</param>
        public virtual bool SupportsClientOrderId(OrderType orderType) => true;

        /// <summary>
        /// Places a new order and assigns a new broker ID to the order
        /// </summary>
        /// <param name="order">The order to be placed</param>
        /// <param name="clientOrderId">
        /// The <c>newClientOrderId</c> to send, or null to omit the parameter entirely (no
        /// <see cref="Interfaces.IOrderLedger"/> wired, or <see cref="SupportsClientOrderId"/>
        /// is false for this order type).
        /// </param>
        /// <param name="onAcknowledged">
        /// Invoked synchronously, before this method returns, with the exchange order id once a
        /// 200 response has been parsed successfully. Not invoked when <paramref name="clientOrderId"/>
        /// is null, or when the response could not be parsed (that case is ambiguous, not a
        /// confirmed acceptance).
        /// </param>
        /// <param name="onConfirmedRejection">
        /// Invoked synchronously when a REST error response definitively tells us the exchange did
        /// NOT accept the order — see <see cref="IsConfirmedRejection"/> for exactly which
        /// responses qualify. Never invoked for network exceptions (those propagate out of this
        /// method entirely — nothing here runs) or for a "duplicate clientOrderId" rejection,
        /// both of which are ambiguous-or-worse about whether the exchange accepted the order and
        /// must leave the ledger intent open for <c>OrderLedgerRecovery</c> to reconcile.
        /// </param>
        /// <returns>True if the request for a new order has been placed, false otherwise</returns>
        public bool PlaceOrder(Order order, string clientOrderId = null, Action<string> onAcknowledged = null, Action onConfirmedRejection = null)
        {
            var body = CreateOrderBody(order);

            if (!string.IsNullOrEmpty(clientOrderId) && SupportsClientOrderId(order.Type))
            {
                body["newClientOrderId"] = clientOrderId;
            }

            var request = new RestRequest($"{ApiPrefix}/{ResolveOrderEndpoint(order.Type)}", Method.POST);

            var response = ExecuteRestRequestWithSignature(request, body);
            if (response.StatusCode == HttpStatusCode.OK)
            {
                var raw = JsonConvert.DeserializeObject<Messages.NewOrder>(response.Content);

                if (string.IsNullOrEmpty(raw?.Id))
                {
                    // HTTP 200 but the body did not parse as expected — we do NOT know whether the
                    // exchange actually accepted the order, so this must not be reported as a
                    // confirmed rejection (nor as an acknowledgement).
                    var errorMessage = $"Error parsing response from place order: {response.Content}";
                    OnOrderEvent(new OrderEvent(
                        order,
                        DateTime.UtcNow,
                        OrderFee.Zero,
                        "Binance Order Event")
                    { Status = OrderStatus.Invalid, Message = errorMessage });
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, (int)response.StatusCode, errorMessage));

                    return true;
                }

                onAcknowledged?.Invoke(raw.Id);
                OnOrderSubmit(raw, order);
                return true;
            }

            var (errorCode, errorText) = TryParseBinanceError(response.Content);
            if (IsConfirmedRejection((int)response.StatusCode, errorCode, errorText))
            {
                onConfirmedRejection?.Invoke();
            }

            var message = $"Order failed, Order Id: {order.Id} timestamp: {order.Time} quantity: {order.Quantity} content: {response.Content}";
            OnOrderEvent(new OrderEvent(
                order,
                DateTime.UtcNow,
                OrderFee.Zero,
                response.Content)
            { Status = OrderStatus.Invalid });
            OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, -1, message));

            return true;
        }

        /// <summary>
        /// Parses a Binance REST error body (<c>{"code":-2010,"msg":"..."}</c>) into its code and
        /// message, or (null, null) when the content is empty or not that shape — which callers
        /// must treat as "we don't actually know what happened", not as evidence of anything.
        /// </summary>
        private static (int? code, string message) TryParseBinanceError(string content)
        {
            if (string.IsNullOrWhiteSpace(content))
            {
                return (null, null);
            }

            try
            {
                var error = JsonConvert.DeserializeObject<Messages.ErrorMessage>(content);
                return error == null ? ((int?)null, null) : (error.Code, error.Message);
            }
            catch (JsonException)
            {
                return (null, null);
            }
        }

        /// <summary>
        /// Whether a Binance REST error response confirms the exchange never accepted the order —
        /// the only condition under which closing the ledger intent is safe.
        /// </summary>
        /// <remarks>
        /// This is a WHITELIST, not a blacklist: everything is treated as "not confirmed" unless it
        /// positively matches one of the known-rejected shapes below. The failure mode of guessing
        /// wrong in either direction is asymmetric — a false "not confirmed" costs one extra
        /// reconciliation call at the next startup; a false "confirmed" erases crash-window
        /// evidence for an order that may actually have reached the exchange. A blacklist defaults
        /// to the expensive mistake for every response shape nobody has thought of yet; a whitelist
        /// defaults to the cheap one.
        ///
        /// docs/api/spot/rest-api.md:117 — HTTP 5XX: "It is important to NOT treat this as a
        /// failure operation; the execution status is UNKNOWN and could have been a success."
        /// The same is true of a transport failure that never reached Binance at all (RestSharp
        /// reports this as <c>StatusCode == 0</c> with no exception thrown — see
        /// <see cref="ExecuteRestRequestInternal"/>).
        ///
        /// docs/api/spot/errors.md — a set of codes are documented as "execution status unknown",
        /// not as rejections: -1000 UNKNOWN, -1001 DISCONNECTED, -1006 UNEXPECTED_RESP, -1007
        /// TIMEOUT ("Send status unknown; execution status unknown"), -1008 SERVER_BUSY, -1016
        /// SERVICE_SHUTTING_DOWN.
        ///
        /// A missing or unparseable code (content did not parse as a Binance error body — e.g. a
        /// proxy error page, an empty body, or a body that parsed as JSON but had no "code" field —
        /// surfaces here as 0, since <see cref="Messages.ErrorMessage.Code"/> is a non-nullable
        /// int) means we don't know what happened and it is not evidence of anything.
        ///
        /// -2010 (NEW_ORDER_REJECTED) is Binance's one generic order-rejection code: it covers both
        /// "Account has insufficient balance for requested action." (a genuine, confirmed
        /// rejection) and "Duplicate order sent." (the opposite — this <c>clientOrderId</c> is
        /// already live at the exchange, from this attempt or a prior one racing a crash). The code
        /// alone cannot tell them apart; only the message text can, and that "duplicate" text is
        /// not unique to -2010 — docs/api/spot/errors.md:367 documents the same message table for
        /// -1010 ERROR_MSG_RECEIVED, -2010 NEW_ORDER_REJECTED, -2011 CANCEL_REJECTED, and -2038
        /// ORDER_AMEND_REJECTED, so the "duplicate" check is not gated on any specific code.
        /// </remarks>
        internal static bool IsConfirmedRejection(int httpStatus, int? code, string message)
        {
            // HTTP 5XX and a transport failure that produced no response at all (StatusCode == 0)
            // both leave execution status unknown at the exchange.
            if (httpStatus >= 500 || httpStatus == 0)
            {
                return false;
            }

            // No code, or a code of 0 (ErrorMessage.Code defaults to 0 when the body parsed as JSON
            // but had no "code" field) — we don't know what happened.
            if (code == null || code == 0)
            {
                return false;
            }

            switch (code)
            {
                case -1000: // UNKNOWN
                case -1001: // DISCONNECTED
                case -1006: // UNEXPECTED_RESP
                case -1007: // TIMEOUT
                case -1008: // SERVER_BUSY
                case -1016: // SERVICE_SHUTTING_DOWN
                    return false;
            }

            if (message != null && message.IndexOf("duplicate", StringComparison.OrdinalIgnoreCase) >= 0)
            {
                return false;
            }

            return true;
        }

        /// <summary>
        /// Create new order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        /// <returns>The payload</returns>
        protected virtual IDictionary<string, object> CreateOrderBody(Order order)
        {
            return CreateOrderBodyCore(order);
        }

        /// <summary>
        /// Create account new order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        protected IDictionary<string, object> CreateOrderBodyCore(Order order)
        {
            // supported time in force values {GTC, IOC, FOK}
            // use GTC as LEAN doesn't support others yet
            var body = new Dictionary<string, object>
            {
                { "symbol", SymbolMapper.GetBrokerageSymbol(order.Symbol) },
                { "quantity", Math.Abs(order.Quantity).ToString(CultureInfo.InvariantCulture) },
                { "side", ConvertOrderDirection(order.Direction) }
            };

            switch (order)
            {
                case LimitOrder limitOrder:
                    body["type"] = (order.Properties as BinanceOrderProperties)?.PostOnly == true
                        ? "LIMIT_MAKER"
                        : "LIMIT";
                    body["price"] = limitOrder.LimitPrice.ToString(CultureInfo.InvariantCulture);
                    // timeInForce is not required for LIMIT_MAKER
                    if (Equals(body["type"], "LIMIT"))
                        body["timeInForce"] = "GTC";
                    break;
                case MarketOrder:
                    body["type"] = "MARKET";
                    break;
                case StopLimitOrder stopLimitOrder:
                    var tickerPrice = GetTickerPrice(order);
                    var stopPrice = stopLimitOrder.StopPrice;
                    if (order.Direction == OrderDirection.Sell)
                    {
                        if (order.SecurityType == SecurityType.CryptoFuture)
                        {
                            body["type"] = stopPrice <= tickerPrice ? "STOP" : "TAKE_PROFIT";
                        }
                        else
                        {
                            body["type"] = stopPrice <= tickerPrice ? "STOP_LOSS_LIMIT" : "TAKE_PROFIT_LIMIT";
                        }
                    }
                    else if (order.SecurityType == SecurityType.CryptoFuture)
                    {
                        body["type"] = stopPrice <= tickerPrice ? "TAKE_PROFIT" : "STOP";
                    }
                    else
                    {
                        body["type"] = stopPrice <= tickerPrice ? "TAKE_PROFIT_LIMIT" : "STOP_LOSS_LIMIT";
                    }

                    body["timeInForce"] = "GTC";
                    body["stopPrice"] = stopPrice.ToStringInvariant();
                    body["price"] = stopLimitOrder.LimitPrice.ToStringInvariant();
                    break;
                case StopMarketOrder stopMarketOrder:
                    if (order.SecurityType == SecurityType.Crypto)
                    {
                        throw new NotSupportedException($"{nameof(BinanceBaseRestApiClient)}.{nameof(CreateOrderBody)}: Unsupported order type: {order.Type} for {SecurityType.Crypto}");
                    }
                    body["type"] = "STOP_MARKET";
                    body["stopPrice"] = stopMarketOrder.StopPrice.ToStringInvariant();

                    break;
                default:
                    throw new NotSupportedException($"{nameof(BinanceBaseRestApiClient)}.{nameof(CreateOrderBody)}: Unsupported order type: {order.Type}");
            }

            return body;
        }

        /// <summary>
        /// Create account cancel order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        protected virtual IEnumerable<IDictionary<string, object>> CreateCancelOrderBody(Order order)
        {
            return CreateCancelOrderBodyCore(order);
        }

        /// <summary>
        /// Create account cancel order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        protected IEnumerable<IDictionary<string, object>> CreateCancelOrderBodyCore(Order order)
        {
            var symbol = SymbolMapper.GetBrokerageSymbol(order.Symbol);
            foreach (var id in order.BrokerId)
            {
                yield return new Dictionary<string, object>()
                {
                    ["symbol"] = symbol,
                    ["orderId"] = id
                };
            }
        }

        /// <summary>
        /// Cancels the order with the specified ID
        /// </summary>
        /// <param name="order">The order to cancel</param>
        /// <returns>True if the request was submitted for cancellation, false otherwise</returns>
        public bool CancelOrder(Order order)
        {
            var success = new List<bool>();
            foreach (var body in CreateCancelOrderBody(order))
            {
                var request = new RestRequest($"{ApiPrefix}/{ResolveOrderEndpoint(order.Type)}", Method.DELETE);

                var response = ExecuteRestRequestWithSignature(request, body);
                success.Add(response.StatusCode == HttpStatusCode.OK);
            }

            var canceled = false;
            if (success.All(a => a))
            {
                OnOrderEvent(new OrderEvent(order,
                    DateTime.UtcNow,
                    OrderFee.Zero,
                    "Binance Order Event")
                { Status = OrderStatus.Canceled });

                canceled = true;
            }
            return canceled;
        }

        /// <summary>
        /// Gets the history for the requested security
        /// </summary>
        /// <param name="request">The historical data request</param>
        /// <returns>An enumerable of bars covering the span specified in the request</returns>
        public IEnumerable<Messages.Kline> GetHistory(Data.HistoryRequest request)
        {
            var resolution = ConvertResolution(request.Resolution);
            var resolutionInMs = (long)request.Resolution.ToTimeSpan().TotalMilliseconds;
            var symbol = SymbolMapper.GetBrokerageSymbol(request.Symbol);
            var startMs = (long)Time.DateTimeToUnixTimeStamp(request.StartTimeUtc) * 1000;
            var endMs = (long)Time.DateTimeToUnixTimeStamp(request.EndTimeUtc) * 1000;

            var endpoint = $"{GetBaseDataEndpoint()}/klines?symbol={symbol}&interval={resolution}&limit=1000";
            if (_restClient?.BaseUrl?.Host.Equals("testnet.binance.vision") == true)
            {
                // we always use the global endpoint for history requests, as not binance testnet available
                endpoint = "https://api.binance.com" + endpoint;
            }

            while (endMs - startMs >= resolutionInMs)
            {
                var timeframe = $"&startTime={startMs}&endTime={endMs}";

                var restRequest = new RestRequest(endpoint + timeframe, Method.GET);
                var response = ExecuteRestRequest(restRequest);

                if (response.StatusCode != HttpStatusCode.OK)
                {
                    throw new Exception($"BinanceBrokerage.GetHistory: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
                }

                var klines = JsonConvert.DeserializeObject<object[][]>(response.Content)
                    .Select(entries => new Messages.Kline(entries))
                    .ToList();

                if (klines.Count > 0)
                {
                    var lastValue = klines[klines.Count - 1];
                    if (Log.DebuggingEnabled)
                    {
                        var windowStartTime = Time.UnixMillisecondTimeStampToDateTime(klines[0].OpenTime);
                        var windowEndTime = Time.UnixMillisecondTimeStampToDateTime(lastValue.OpenTime + resolutionInMs);
                        Log.Debug($"BinanceRestApiClient.GetHistory(): Received [{symbol}] data for timeperiod from {windowStartTime.ToStringInvariant()} to {windowEndTime.ToStringInvariant()}..");
                    }
                    startMs = lastValue.OpenTime + resolutionInMs;

                    foreach (var kline in klines)
                    {
                        yield return kline;
                    }
                }
                else
                {
                    // if there is no data just break
                    break;
                }
            }
        }

        /// <summary>
        /// Every fill on ONE brokerage symbol between two instants.
        /// </summary>
        /// <remarks>
        /// ONE SYMBOL, OR THE WHOLE ACCOUNT - see <see cref="AccountTradesRequireSymbol"/>. Spot and
        /// margin require a symbol, so the caller must supply the list it cares about and accept
        /// that a fill outside that list is invisible; futures does not, so
        /// <paramref name="brokerageSymbol"/> may be null there and one call covers everything.
        ///
        /// PAGING IS BY TIME, NOT BY <c>fromId</c>. Futures rejects <c>fromId</c> together with
        /// <c>startTime</c>/<c>endTime</c>, so a single paging strategy that works everywhere has to
        /// walk the window forward: take a page, advance the window start to the last fill's
        /// timestamp, dedupe by trade id. The dedupe is what makes re-including the boundary
        /// millisecond safe, and re-including it is what stops fills that share that millisecond
        /// from being skipped.
        ///
        /// THROWS on a failed request. A caller that turns "the exchange refused to answer" into an
        /// empty list has manufactured the exact false negative this method exists to prevent.
        /// </remarks>
        /// <param name="brokerageSymbol">Binance symbol, e.g. <c>BTCUSDT</c>. Null asks for the whole
        /// account, which is only legal where <see cref="AccountTradesRequireSymbol"/> is false.</param>
        /// <param name="startTimeUtc">Window start (inclusive)</param>
        /// <param name="endTimeUtc">Window end (inclusive)</param>
        /// <returns>Fills ordered by time; empty when there were none in the window</returns>
        public virtual List<Messages.AccountTrade> GetAccountTrades(string brokerageSymbol, DateTime startTimeUtc, DateTime endTimeUtc)
        {
            if (string.IsNullOrEmpty(brokerageSymbol) && AccountTradesRequireSymbol)
            {
                throw new ArgumentException(
                    $"A brokerage symbol is required: {ApiPrefix}/{AccountTradesEndpoint} rejects a symbol-less " +
                    "request with -1102, so there is no all-symbols form here.", nameof(brokerageSymbol));
            }

            var trades = new List<Messages.AccountTrade>();
            // Keyed by the SYMBOL-QUALIFIED id, not the bare trade id: Binance trade ids are unique
            // per symbol only, and a symbol-less futures page spans many symbols, so a bare-id set
            // would silently discard a real fill that happens to share an id with another symbol's.
            var seen = new HashSet<string>();
            var target = string.IsNullOrEmpty(brokerageSymbol) ? "the whole account" : brokerageSymbol;

            var chunkStart = startTimeUtc;
            while (chunkStart <= endTimeUtc)
            {
                var chunkEnd = chunkStart + MaxAccountTradesWindow;
                if (chunkEnd > endTimeUtc)
                {
                    chunkEnd = endTimeUtc;
                }

                var pageStartMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(chunkStart);
                var chunkEndMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(chunkEnd);
                var pages = 0;

                while (pageStartMs <= chunkEndMs)
                {
                    var page = GetAccountTradesPage(brokerageSymbol, pageStartMs, chunkEndMs);
                    if (page.Length == 0)
                    {
                        break;
                    }

                    var added = 0;
                    foreach (var trade in page)
                    {
                        if (seen.Add(trade.ExecutionId))
                        {
                            trades.Add(trade);
                            added++;
                        }
                    }

                    if (page.Length < AccountTradesPageSize || added == 0)
                    {
                        break;
                    }

                    if (++pages >= AccountTradesMaxPages)
                    {
                        throw new Exception($"BinanceBrokerage.GetAccountTrades: {target} did not finish paging after " +
                            $"{AccountTradesMaxPages} pages ({trades.Count} fills so far). Refusing to report a partial history as complete.");
                    }

                    // Re-includes the boundary millisecond on purpose; the id dedupe above absorbs
                    // the overlap. Advancing past it would drop any fill sharing that millisecond.
                    pageStartMs = page.Max(t => t.Time);
                }

                if (chunkEnd >= endTimeUtc)
                {
                    break;
                }
                chunkStart = chunkEnd;
            }

            return trades.OrderBy(t => t.Time).ThenBy(t => t.Id).ToList();
        }

        private Messages.AccountTrade[] GetAccountTradesPage(string brokerageSymbol, long startMs, long endMs)
        {
            // Signed GET: Binance requires every parameter in the query string AND the signature
            // computed over that exact string, so the query is assembled here rather than handed to
            // ExecuteRestRequestWithSignature - that helper signs only "timestamp=..." and would
            // leave these parameters out of the signed payload.
            // symbol is OMITTED entirely when there is none - sending "symbol=" empty would be a
            // malformed value rather than an absent parameter, and futures validates values.
            var symbolParameter = string.IsNullOrEmpty(brokerageSymbol) ? string.Empty : $"symbol={brokerageSymbol}&";
            var query = $"{symbolParameter}startTime={startMs}&endTime={endMs}" +
                $"&limit={AccountTradesPageSize}&timestamp={GetNonce()}";
            var request = new RestRequest($"{ApiPrefix}/{AccountTradesEndpoint}?{query}&signature={AuthenticationToken(query)}", Method.GET);
            request.AddHeader(KeyHeader, ApiKey);

            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetAccountTrades: request failed: [{(int)response.StatusCode}] " +
                    $"{response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<Messages.AccountTrade[]>(response.Content) ?? Array.Empty<Messages.AccountTrade>();
        }

        /// <summary>
        /// Ticker Price Change Statistics
        /// </summary>
        public PriceChangeStatistics[] GetTickerPriceChangeStatistics()
        {
            var endpoint = TickerPriceChangeStatisticsEndpoint;
            var request = new RestRequest(endpoint, Method.GET);

            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetCashBalance: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<PriceChangeStatistics[]>(response.Content);
        }

        /// <summary>
        /// Check User Data stream listen key is alive
        /// </summary>
        /// <returns></returns>
        public virtual bool SessionKeepAlive()
        {
            if (string.IsNullOrEmpty(SessionId))
            {
                throw new Exception("BinanceBrokerage:UserStream. listenKey wasn't allocated or has been refused.");
            }

            var ping = new RestRequest(UserDataStreamEndpoint, Method.PUT);
            ping.AddHeader(KeyHeader, ApiKey);
            ping.AddParameter(
                "application/x-www-form-urlencoded",
                Encoding.UTF8.GetBytes($"listenKey={SessionId}"),
                ParameterType.RequestBody
            );

            var pong = ExecuteRestRequest(ping);
            return pong.StatusCode == HttpStatusCode.OK;
        }

        /// <summary>
        /// Stops the session
        /// </summary>
        public virtual void StopSession()
        {
            if (!string.IsNullOrEmpty(SessionId))
            {
                var request = new RestRequest(UserDataStreamEndpoint, Method.DELETE);
                request.AddHeader(KeyHeader, ApiKey);
                request.AddParameter(
                    "application/x-www-form-urlencoded",
                    Encoding.UTF8.GetBytes($"listenKey={SessionId}"),
                    ParameterType.RequestBody
                );
                if (ExecuteRestRequest(request).StatusCode == HttpStatusCode.OK)
                {
                    SessionId = null;
                }
            }
        }

        /// <summary>
        /// Provides the current tickers price
        /// </summary>
        /// <returns></returns>
        public PriceTicker[] GetTickers()
        {
            var endpoint = $"{GetBaseDataEndpoint()}/ticker/price";
            var req = new RestRequest(endpoint, Method.GET);
            var response = ExecuteRestRequest(req);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetTick: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<PriceTicker[]>(response.Content);
        }

        /// <summary>
        /// Start user data stream
        /// </summary>
        public virtual string CreateListenKey()
        {
            var request = new RestRequest(UserDataStreamEndpoint, Method.POST);
            request.AddHeader(KeyHeader, ApiKey);

            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.StartSession: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            var content = JObject.Parse(response.Content);
            lock (_listenKeyLocker)
            {
                // BinanceCrossMargin use 'token' instead of 'listenKey' for the session id
                SessionId = content.Value<string>("listenKey") ?? content.Value<string>("token");
            }

            if (string.IsNullOrEmpty(SessionId))
            {
                throw new Exception($"BinanceBrokerage.StartSession: listenKey wasn't allocated or has been refused. Response content: {response.Content}");
            }

            return SessionId;
        }

        /// <summary>
        /// Performs application-defined tasks associated with freeing, releasing, or resetting unmanaged resources.
        /// </summary>
        public void Dispose()
        {
            _cancellationToken.DisposeSafely();
        }

        protected virtual string GetBaseDataEndpoint()
        {
            return "/api/v3";
        }

        /// <summary>
        /// Executes a REST request with a signature if required, handling rate limits and retries on HTTP 429 responses.
        /// </summary>
        /// <param name="request">The REST request to execute.</param>
        /// <param name="body">Optional request body parameters.</param>
        /// <returns>The response from the REST API.</returns>
        protected IRestResponse ExecuteRestRequestWithSignature(IRestRequest request, IDictionary<string, object> body = default)
        {
            return ExecuteRestRequestInternal(request, body, true);
        }

        /// <summary>
        /// Executes a REST request while handling rate limits and retries on HTTP 429 responses.
        /// </summary>
        /// <param name="request">The REST request to execute.</param>
        /// <returns>The response from the REST API.</returns>
        protected IRestResponse ExecuteRestRequest(IRestRequest request)
        {
            return ExecuteRestRequestInternal(request, null, false);
        }

        /// <summary>
        /// Executes a REST request internally with optional signature authentication.
        /// Handles rate limiting and retries failed requests due to HTTP 429 responses.
        /// </summary>
        /// <param name="request">The REST request to execute.</param>
        /// <param name="body">Optional request body parameters.</param>
        /// <param name="useSignature">Indicates whether to include a signature in the request.</param>
        /// <returns>The response from the REST API.</returns>
        private IRestResponse ExecuteRestRequestInternal(IRestRequest request, IDictionary<string, object> body, bool useSignature)
        {
            const int maxAttempts = 10;
            var attempts = 0;
            IRestResponse response;

            do
            {
                if (!_restRateLimiter.WaitToProceed(TimeSpan.Zero))
                {
                    Log.Trace("Brokerage.OnMessage(): " + new BrokerageMessageEvent(BrokerageMessageType.Warning, "RateLimit",
                        "The API request has been rate limited. To avoid this message, please reduce the frequency of API calls."));

                    _restRateLimiter.WaitToProceed();
                }

                if (useSignature)
                {
                    request.AddOrUpdateHeader(KeyHeader, ApiKey);

                    if (body != null)
                    {
                        // Remove the old 'signature' before generating a new authenticated token
                        body.Remove("signature");

                        body["timestamp"] = GetNonce();
                        body["signature"] = AuthenticationToken(body.ToQueryString());

                        request.AddOrUpdateParameter("application/x-www-form-urlencoded", Encoding.UTF8.GetBytes(body.ToQueryString()), ParameterType.RequestBody);
                    }
                    else
                    {
                        var nonce = GetNonce();
                        var queryString = $"timestamp={nonce}";

                        request.AddOrUpdateParameter("timestamp", nonce.ToStringInvariant(), ParameterType.QueryString);
                        request.AddOrUpdateParameter("signature", AuthenticationToken(queryString), ParameterType.QueryString);
                    }
                }

                response = _restClient.Execute(request);

                // Retry on HTTP 429 (Too Many Requests), with exponential backoff using WaitOne as an additional safeguard.
            } while (++attempts < maxAttempts && (int)response.StatusCode == 429 && !_cancellationToken.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(1 * attempts)));

            return response;
        }

        private decimal GetTickerPrice(Order order)
        {
            var security = _securityProvider.GetSecurity(order.Symbol);
            var tickerPrice = order.Direction == OrderDirection.Buy ? security.AskPrice : security.BidPrice;
            if (tickerPrice == 0)
            {
                var brokerageSymbol = SymbolMapper.GetBrokerageSymbol(order.Symbol);
                var tickers = GetTickers();
                var ticker = tickers.FirstOrDefault(t => t.Symbol == brokerageSymbol);
                if (ticker == null)
                {
                    throw new KeyNotFoundException($"BinanceBrokerage: Unable to resolve currency conversion pair: {order.Symbol}");
                }
                tickerPrice = ticker.Price;
            }
            return tickerPrice;
        }

        /// <summary>
        /// Timestamp in milliseconds
        /// </summary>
        /// <returns></returns>
        protected long GetNonce()
        {
            return BinanceExtensions.GetNonce();
        }

        /// <summary>
        /// Creates a signature for signed endpoints
        /// </summary>
        /// <param name="payload">the body of the request</param>
        /// <returns>a token representing the request params</returns>
        protected string AuthenticationToken(string payload)
        {
            return BinanceExtensions.GetAuthenticationToken(ApiSecret, payload);
        }

        private static string ConvertOrderDirection(OrderDirection orderDirection)
        {
            if (orderDirection == OrderDirection.Buy || orderDirection == OrderDirection.Sell)
            {
                return orderDirection.ToString().LazyToUpper();
            }

            throw new NotSupportedException($"BinanceBrokerage.ConvertOrderDirection: Unsupported order direction: {orderDirection}");
        }


        private readonly Dictionary<Resolution, string> _knownResolutions = new Dictionary<Resolution, string>()
        {
            { Resolution.Minute, "1m" },
            { Resolution.Hour,   "1h" },
            { Resolution.Daily,  "1d" }
        };

        private string ConvertResolution(Resolution resolution)
        {
            if (_knownResolutions.ContainsKey(resolution))
            {
                return _knownResolutions[resolution];
            }
            else
            {
                throw new ArgumentException($"BinanceBrokerage.ConvertResolution: Unsupported resolution type: {resolution}");
            }
        }

        /// <summary>
        /// Event invocator for the OrderFilled event
        /// </summary>
        /// <param name="newOrder">The brokerage order submit result</param>
        /// <param name="order">The lean order</param>
        private void OnOrderSubmit(Messages.NewOrder newOrder, Order order)
        {
            try
            {
                OrderSubmit?.Invoke(
                    this,
                    new BinanceOrderSubmitEventArgs(newOrder.Id, order));

                // Generate submitted event
                OnOrderEvent(new OrderEvent(
                    order,
                    Time.UnixMillisecondTimeStampToDateTime(newOrder.Time),
                    OrderFee.Zero,
                    "Binance Order Event")
                { Status = OrderStatus.Submitted }
                );
                Log.Trace($"Order submitted successfully - OrderId: {order.Id}");
            }
            catch (Exception err)
            {
                Log.Error(err);
            }
        }

        /// <summary>
        /// Event invocator for the OrderFilled event
        /// </summary>
        /// <param name="e">The OrderEvent</param>
        private void OnOrderEvent(OrderEvent e)
        {
            try
            {
                Log.Debug("Brokerage.OnOrderEvent(): " + e);

                OrderStatusChanged?.Invoke(this, e);
            }
            catch (Exception err)
            {
                Log.Error(err);
            }
        }

        /// <summary>
        /// Event invocator for the Message event
        /// </summary>
        /// <param name="e">The error</param>
        protected virtual void OnMessage(BrokerageMessageEvent e)
        {
            try
            {
                if (e.Type == BrokerageMessageType.Error)
                {
                    Log.Error("Brokerage.OnMessage(): " + e);
                }
                else
                {
                    Log.Trace("Brokerage.OnMessage(): " + e);
                }

                Message?.Invoke(this, e);
            }
            catch (Exception err)
            {
                Log.Error(err);
            }
        }
    }
}
