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
using QuantConnect.Configuration;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Orders.Fees;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;
using System;
using System.Collections.Concurrent;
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
    public abstract partial class BinanceBaseRestApiClient : IDisposable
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

        /// <summary>Account-trades endpoint for one product; the untyped shape by default.</summary>
        protected virtual string AccountTradesEndpointFor(SecurityType? securityType) => AccountTradesEndpoint;

        /// <summary>Longest account-trades window for one product; the untyped shape by default.</summary>
        protected virtual TimeSpan MaxAccountTradesWindowFor(SecurityType? securityType) => MaxAccountTradesWindow;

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
        /// Default receive window in milliseconds sent with signed REST requests (<c>recvWindow</c>).
        /// </summary>
        internal const long DefaultRecvWindowMs = 10000;

        /// <summary>
        /// Receive window in milliseconds sent with signed REST requests (<c>recvWindow</c>).
        /// Binance defaults to 5000ms when omitted; 10000ms absorbs transient network jitter while
        /// request signing is deferred until after rate-limiter acquisition.
        /// </summary>
        protected virtual long RecvWindowMs => DefaultRecvWindowMs;

        /// <summary>
        /// Default futures leverage applied once per symbol when <c>binance-futures-leverage</c>
        /// is not configured.
        /// </summary>
        internal const int DefaultFuturesLeverageValue = 5;

        private const int UnsupportedLeverageSentinel = -1;
        private readonly ConcurrentDictionary<string, int> _configuredLeverageBySymbol = new(StringComparer.OrdinalIgnoreCase);
        private int? _futuresLeverageOverride;

        /// <summary>
        /// Target futures leverage applied once per symbol before submitting non-reduce-only orders.
        /// Reads <c>Config.GetInt("binance-futures-leverage", 5)</c> unless overridden (e.g. in tests).
        /// Values <c>&lt;= 0</c> disable explicit leverage configuration.
        /// </summary>
        internal int DefaultFuturesLeverage
        {
            get => _futuresLeverageOverride ?? Config.GetInt("binance-futures-leverage", DefaultFuturesLeverageValue);
            set => _futuresLeverageOverride = value;
        }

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
        /// Resolves the REST endpoint used to place / cancel the given order, relative to
        /// <see cref="ApiPrefix"/>. Takes the whole order because one client can front several
        /// products (Portfolio Margin routes by <see cref="Order.SecurityType"/>).
        /// </summary>
        protected virtual string ResolveOrderEndpoint(Order order)
        {
            return "order";
        }

        /// <summary>
        /// Gets the total account cash balance for specified account type
        /// </summary>
        /// <returns></returns>
        protected BalanceEntry[] GetCashBalance(string apiPrefix)
        {
            return ToCashBalances(GetAccountInformation(apiPrefix));
        }

        /// <summary>
        /// The whole <c>/account</c> reply, account-level fields included.
        /// </summary>
        /// <remarks>
        /// <see cref="GetCashBalance()"/> keeps only the balances, which is all the engine needs; the
        /// margin slot needs the account-level numbers off the SAME reply. Asking twice would cost a
        /// second weighted request and could hand two callers two different snapshots of one account.
        /// Uses <see cref="ApiPrefix"/>, so the futures clients — which read their balances off a
        /// different prefix by overriding <see cref="GetCashBalance()"/> — must override this too
        /// before anyone calls it on them.
        /// </remarks>
        public virtual AccountInformation GetAccountInformation()
        {
            return GetAccountInformation(ApiPrefix);
        }

        /// <summary>
        /// The whole <c>/account</c> reply for the given API prefix. THROWS on a failed request —
        /// an empty account is not a legal answer to a question the exchange refused.
        /// </summary>
        protected AccountInformation GetAccountInformation(string apiPrefix)
        {
            var request = new RestRequest($"{apiPrefix}/account", Method.GET);

            var response = ExecuteRestRequestWithSignature(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetCashBalance: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<AccountInformation>(response.Content, CreateAccountConverter());
        }

        /// <summary>
        /// The balances an account reply carries, minus the zero rows the venue pads it with.
        /// </summary>
        internal static BalanceEntry[] ToCashBalances(AccountInformation account)
        {
            return account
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
        /// Writes the ledger key into an outbound place-order body under the parameter name Binance
        /// documents for it — <c>newClientOrderId</c>, docs/api/spot/rest-api.md:2153 ("A unique id
        /// among open orders").
        ///
        /// Pulled out of <see cref="PlaceOrder"/> for the same reason
        /// <c>OKXRestApiClient.BuildOrderQuery</c> was: PlaceOrder itself cannot be unit-tested
        /// (it makes the REST call), and this one parameter name is the entire outbound half of the
        /// key contract. Both the name and the gate matter — an order type routed through a
        /// different endpoint (<see cref="SupportsClientOrderId"/>) must NOT receive this key.
        /// </summary>
        internal void ApplyClientOrderId(IDictionary<string, object> body, OrderType orderType, string clientOrderId)
        {
            if (!string.IsNullOrEmpty(clientOrderId) && SupportsClientOrderId(orderType))
            {
                body["newClientOrderId"] = clientOrderId;
            }
        }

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
            ApplyClientOrderId(body, order.Type, clientOrderId);

            var brokerageSymbol = body.TryGetValue("symbol", out var symbolObj)
                ? symbolObj?.ToString()
                : SymbolMapper.GetBrokerageSymbol(order.Symbol);
            EnsureFuturesLeverage(order, brokerageSymbol);

            var request = new RestRequest($"{ApiPrefix}/{ResolveOrderEndpoint(order)}", Method.POST);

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
        /// 默认判为「确认拒单」（返回 true）；执行状态未知或有歧义的情况必须在下面显式列出排除。
        /// 两个方向的误判代价不对称：
        /// - 误判为"未确认"：下一次启动多一次对账，但 OrderLedgerRecovery 本身不会告警
        /// - 误判为"已确认"：永久抹掉这条意图在崩溃窗口的证据（该意图可能已在交易所成交）。
        ///   更严重的是，OrderLedgerRecovery 对每条未 ack 的意图都会告警，Compact 永不清它——这条告警会在每次启动重复，直到人工处理。
        ///
        /// **必须在下面 switch 中显式列出所有"执行状态未知"的错误码。** 新增一个新的语义为 execution-status-unknown 的错误码时，如果没加进 switch，它会被当成确认拒单，导致上述永久告警。
        ///
        /// docs/api/spot/rest-api.md:117 — HTTP 5XX: "It is important to NOT treat this as a
        /// failure operation; the execution status is UNKNOWN and could have been a success."
        /// 同样地，完全未到达交易所的传输失败（RestSharp 报告为 <c>StatusCode == 0</c>，无异常 —— 见 <see cref="ExecuteRestRequestInternal"/>）也是执行状态未知。
        ///
        /// docs/api/spot/errors.md 标记为"执行状态未知"而非拒单的错误码：
        /// -1000 UNKNOWN, -1001 DISCONNECTED, -1006 UNEXPECTED_RESP, -1007 TIMEOUT
        /// ("Send status unknown; execution status unknown"), -1008 SERVER_BUSY, -1016 SERVICE_SHUTTING_DOWN.
        ///
        /// 缺失或无法解析的错误码（响应体未能解析为币安错误格式 —— 如代理错误页、空响应、或 JSON 但无 "code" 字段 ——
        /// 在此呈现为 0，因为 <see cref="Messages.ErrorMessage.Code"/> 非 nullable）表示我们不知道发生了什么，这不是任何东西的证据。
        ///
        /// -2010 (NEW_ORDER_REJECTED) 是币安唯一的通用订单拒单码：既可能是"账户余额不足"（真实的、已确认的拒单），
        /// 也可能是"重复订单"（相反 —— 该 clientOrderId 已在交易所活动，来自本次尝试或因崩溃碰撞的先前尝试）。
        /// 仅凭错误码无法区分；只能通过消息文本，而"duplicate"文本并不特有于 -2010 ——
        /// docs/api/spot/errors.md:367 为 -1010 ERROR_MSG_RECEIVED, -2010 NEW_ORDER_REJECTED, -2011 CANCEL_REJECTED,
        /// -2038 ORDER_AMEND_REJECTED 记录了相同的消息表，所以"duplicate"检查不限于任何特定错误码。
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
        /// Ensures explicit leverage is set for futures contracts before submitting an order.
        /// No-op on Spot / Cross Margin clients; overridden by Futures and Portfolio Margin clients.
        /// </summary>
        protected virtual void EnsureFuturesLeverage(Order order, string brokerageSymbol)
        {
        }

        /// <summary>
        /// Sets futures leverage once per symbol via signed <c>POST</c> to <paramref name="leverageEndpoint"/>.
        /// Signed strictly AFTER rate-limiter acquisition via <see cref="ExecuteRestRequestWithSignature"/>,
        /// with <see cref="RecvWindowMs"/> and RFC 3986 percent-encoding. Never throws or aborts order submission.
        /// </summary>
        protected void EnsureFuturesLeverageCore(Order order, string brokerageSymbol, string leverageEndpoint)
        {
            if (order == null ||
                order.SecurityType != SecurityType.CryptoFuture ||
                string.IsNullOrWhiteSpace(brokerageSymbol) ||
                string.IsNullOrWhiteSpace(leverageEndpoint))
            {
                return;
            }

            var targetLeverage = DefaultFuturesLeverage;
            if (targetLeverage <= 0 || IsReduceOnlyOrder(order))
            {
                return;
            }

            if (_configuredLeverageBySymbol.TryGetValue(brokerageSymbol, out var cached) &&
                (cached == targetLeverage || cached == UnsupportedLeverageSentinel))
            {
                return;
            }

            try
            {
                var leverageBody = new Dictionary<string, object>
                {
                    ["symbol"] = brokerageSymbol,
                    ["leverage"] = targetLeverage.ToStringInvariant()
                };
                var request = new RestRequest(leverageEndpoint, Method.POST);
                var response = ExecuteRestRequestWithSignature(request, leverageBody);

                if (response.StatusCode == HttpStatusCode.OK)
                {
                    _configuredLeverageBySymbol[brokerageSymbol] = targetLeverage;
                    Log.Trace($"{GetType().Name}.EnsureFuturesLeverage(): set {brokerageSymbol} leverage to {targetLeverage}x via {leverageEndpoint}.");
                    return;
                }

                var (errorCode, errorText) = TryParseBinanceError(response.Content);
                if (errorCode == -4028)
                {
                    _configuredLeverageBySymbol[brokerageSymbol] = UnsupportedLeverageSentinel;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, errorCode.Value,
                        $"{GetType().Name}.EnsureFuturesLeverage(): leverage {targetLeverage}x is not valid for {brokerageSymbol} " +
                        $"via {leverageEndpoint} ({errorText}); caching skip for this symbol and proceeding with order."));
                    return;
                }

                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, errorCode ?? (int)response.StatusCode,
                    $"{GetType().Name}.EnsureFuturesLeverage(): failed to set {brokerageSymbol} leverage to {targetLeverage}x " +
                    $"via {leverageEndpoint}: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}. Proceeding with order."));
            }
            catch (Exception exception)
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, -1,
                    $"{GetType().Name}.EnsureFuturesLeverage(): exception setting {brokerageSymbol} leverage to {targetLeverage}x " +
                    $"via {leverageEndpoint}: {exception.Message}. Proceeding with order."));
            }
        }

        /// <summary>
        /// True when the order explicitly requests reduce-only execution.
        /// </summary>
        protected static bool IsReduceOnlyOrder(Order order)
        {
            var properties = order?.Properties;
            if (properties == null || properties is BinanceOrderProperties || properties is ArbitrageOrderProperties)
            {
                return false;
            }

            if (properties is GateOrderProperties { ReduceOnly: true }
                or BybitOrderProperties { ReduceOnly: true }
                or dYdXOrderProperties { ReduceOnly: true }
                or FTXOrderProperties { ReduceOnly: true })
            {
                return true;
            }

            var reduceOnlyProp = properties.GetType().GetProperty("ReduceOnly");
            if (reduceOnlyProp != null && reduceOnlyProp.CanRead &&
                (reduceOnlyProp.PropertyType == typeof(bool) || reduceOnlyProp.PropertyType == typeof(bool?)))
            {
                return reduceOnlyProp.GetValue(properties) is true;
            }

            return false;
        }

        /// <summary>
        /// True when the order explicitly requests maker-only (post-only) execution via either
        /// <see cref="BinanceOrderProperties.PostOnly"/> or the venue-neutral
        /// <see cref="ArbitrageOrderProperties.PostOnly"/> marker.
        /// </summary>
        protected static bool IsPostOnlyOrder(Order order)
        {
            return (order.Properties as BinanceOrderProperties)?.PostOnly == true
                || ArbitrageOrderClassification.IsPostOnly(order.Properties);
        }

        /// <summary>
        /// Converts a Spot-style post-only body (<c>type=LIMIT_MAKER</c>) to Binance Futures
        /// post-only (<c>type=LIMIT</c>, <c>timeInForce=GTX</c>). Binance UM Futures (<c>/fapi/v1/order</c>),
        /// Coin-M Futures (<c>/dapi/v1/order</c>), and Portfolio Margin UM (<c>/papi/v1/um/order</c>) do not
        /// accept <c>LIMIT_MAKER</c> and require <c>timeInForce=GTX</c> (Good Till Crossing) instead.
        /// </summary>
        protected static void ApplyFuturesPostOnly(IDictionary<string, object> body)
        {
            if (body.TryGetValue("type", out var type) && Equals(type, "LIMIT_MAKER"))
            {
                body["type"] = "LIMIT";
                body["timeInForce"] = "GTX";
            }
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
                    body["type"] = IsPostOnlyOrder(order)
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
                var request = new RestRequest($"{ApiPrefix}/{ResolveOrderEndpoint(order)}", Method.DELETE);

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

            var endpoint = $"{GetBaseDataEndpoint(request.Symbol.SecurityType)}/klines?symbol={Uri.EscapeDataString(symbol)}&interval={resolution}&limit=1000";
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
        public virtual List<Messages.AccountTrade> GetAccountTrades(string brokerageSymbol, DateTime startTimeUtc, DateTime endTimeUtc, SecurityType? securityType = null)
        {
            if (string.IsNullOrEmpty(brokerageSymbol) && AccountTradesRequireSymbol)
            {
                throw new ArgumentException(
                    $"A brokerage symbol is required: {ApiPrefix}/{AccountTradesEndpointFor(securityType)} rejects a symbol-less " +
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
                var chunkEnd = chunkStart + MaxAccountTradesWindowFor(securityType);
                if (chunkEnd > endTimeUtc)
                {
                    chunkEnd = endTimeUtc;
                }

                var pageStartMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(chunkStart);
                var chunkEndMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(chunkEnd);
                var pages = 0;

                while (pageStartMs <= chunkEndMs)
                {
                    var page = GetAccountTradesPage(AccountTradesEndpointFor(securityType), brokerageSymbol, pageStartMs, chunkEndMs);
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

        /// <summary>
        /// Builds the unsigned, RFC 3986 percent-encoded query string for signed account-trade requests
        /// (<c>myTrades</c> / <c>userTrades</c>). Percent-encoding <paramref name="brokerageSymbol"/> BEFORE
        /// computing the HMAC-SHA256 signature guarantees that the signed payload is byte-for-byte identical
        /// to the HTTP wire query string RestSharp transmits (critical for non-ASCII symbols such as
        /// <c>币安人生USDT</c>, which otherwise trigger Binance <c>-1022 Signature for this request is not valid</c>).
        /// </summary>
        internal static string BuildAccountTradesQueryString(
            string brokerageSymbol,
            long startMs,
            long endMs,
            int limit,
            long nonce,
            long recvWindow = DefaultRecvWindowMs)
        {
            // symbol is OMITTED entirely when there is none - sending "symbol=" empty would be a
            // malformed value rather than an absent parameter, and futures validates values.
            var symbolParameter = string.IsNullOrEmpty(brokerageSymbol)
                ? string.Empty
                : $"symbol={Uri.EscapeDataString(brokerageSymbol)}&";
            return $"{symbolParameter}startTime={startMs.ToStringInvariant()}&endTime={endMs.ToStringInvariant()}&limit={limit.ToStringInvariant()}&recvWindow={recvWindow.ToStringInvariant()}&timestamp={nonce.ToStringInvariant()}";
        }

        /// <summary>
        /// Builds an RFC 3986 percent-encoded form/query string from request parameters so that
        /// signed POST/DELETE bodies and their HMAC-SHA256 inputs match byte-for-byte even when
        /// parameter values contain non-ASCII or reserved characters.
        /// </summary>
        internal static string ToEncodedQueryString(IDictionary<string, object> pairs)
        {
            return string.Join("&", pairs.Select(pair =>
                $"{Uri.EscapeDataString(pair.Key)}={Uri.EscapeDataString(Convert.ToString(pair.Value, CultureInfo.InvariantCulture) ?? string.Empty)}"));
        }

        private Messages.AccountTrade[] GetAccountTradesPage(string endpoint, string brokerageSymbol, long startMs, long endMs)
        {
            // Signed GET: Binance requires every parameter in the query string AND the signature
            // computed over that exact percent-encoded string. Signing inside ExecuteSignedGetRequest
            // guarantees GetNonce() runs AFTER rate-limiter acquisition (and refreshes on HTTP 429
            // retries) so queued requests never fail with -1021.
            var response = ExecuteSignedGetRequest(
                $"{ApiPrefix}/{endpoint}",
                nonce => BuildAccountTradesQueryString(brokerageSymbol, startMs, endMs, AccountTradesPageSize, nonce, RecvWindowMs));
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
        /// FORK: exchangeInfo endpoint of this client's API family. Spot / margin read /api/v3;
        /// the futures clients override with their own prefix.
        /// </summary>
        protected virtual string ExchangeInfoEndpoint => "/api/v3/exchangeInfo";

        /// <summary>
        /// FORK: trading rules of every symbol, from the SAME host this client trades against.
        /// That is the point: production and testnet publish different rules, and the csv can only
        /// hold one of them. Returns null when the venue could not be reached.
        /// </summary>
        public virtual Messages.ExchangeInfo GetExchangeInfo()
        {
            var request = new RestRequest(ExchangeInfoEndpoint, Method.GET);
            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK || string.IsNullOrEmpty(response.Content))
            {
                Log.Error($"BinanceBaseRestApiClient.GetExchangeInfo(): [{(int)response.StatusCode}] " +
                          $"{response.StatusDescription} {response.ErrorMessage} ({ExchangeInfoEndpoint})");
                return null;
            }
            return JsonConvert.DeserializeObject<Messages.ExchangeInfo>(response.Content);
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
        /// Last traded price of ONE market (<c>/ticker/price?symbol=</c>, unsigned, request weight 2),
        /// or null when the venue has no such market or would not answer.
        /// </summary>
        /// <remarks>
        /// Null rather than a throw, because the common caller asks about a pair that may simply not
        /// be listed (a fee-balance coin with no market against the account's quote currency) — and
        /// for the caller a transport failure has the identical consequence: no price, so nothing is
        /// written. The reason is logged here so the two are still distinguishable in the log.
        /// <see cref="GetTickers"/> asks for the whole board instead; this one is for the case where
        /// a single asset needs pricing and pulling ~3000 rows every minute would be the wasteful way.
        /// </remarks>
        public virtual PriceTicker GetTicker(string brokerageSymbol, SecurityType? securityType = null)
        {
            var request = new RestRequest($"{GetBaseDataEndpoint(securityType)}/ticker/price?symbol={Uri.EscapeDataString(brokerageSymbol)}", Method.GET);

            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                Log.Trace($"BinanceBaseRestApiClient.GetTicker({brokerageSymbol}): [{(int)response.StatusCode}] " +
                    $"{response.StatusDescription}, Content: {response.Content}");
                return null;
            }

            return JsonConvert.DeserializeObject<PriceTicker>(response.Content);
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

        /// <summary>Public-data endpoint for one product; the untyped shape by default.</summary>
        protected virtual string GetBaseDataEndpoint(SecurityType? securityType) => GetBaseDataEndpoint();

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
        /// The configured REST base URL (exposed for unit tests verifying endpoint routing).
        /// </summary>
        internal Uri BaseUrl => _restClient?.BaseUrl;

        /// <summary>
        /// Executes a REST request while handling rate limits and retries on HTTP 429 responses.
        /// </summary>
        /// <param name="request">The REST request to execute.</param>
        /// <returns>The response from the REST API.</returns>
        protected virtual IRestResponse ExecuteRestRequest(IRestRequest request)
        {
            return ExecuteRestRequestInternal(request, null, false);
        }

        /// <summary>
        /// Executes a signed GET request whose query string contains endpoint-specific parameters.
        /// Acquires the REST rate limiter BEFORE calling <see cref="GetNonce"/> and computing the
        /// HMAC-SHA256 signature (including on HTTP 429 retries) so queued requests never carry a
        /// stale timestamp outside <see cref="RecvWindowMs"/>.
        /// </summary>
        /// <param name="endpointPath">Full endpoint path (e.g. <c>/api/v3/myTrades</c>).</param>
        /// <param name="buildUnsignedQuery">
        /// Builds the unsigned, RFC 3986 percent-encoded query string for a given millisecond nonce.
        /// </param>
        /// <returns>The response from the REST API.</returns>
        protected IRestResponse ExecuteSignedGetRequest(string endpointPath, Func<long, string> buildUnsignedQuery)
        {
            return ExecuteWithRateLimitAndRetry(() =>
            {
                var query = buildUnsignedQuery(GetNonce());
                var signature = AuthenticationToken(query);
                var request = new RestRequest($"{endpointPath}?{query}&signature={signature}", Method.GET);
                request.AddHeader(KeyHeader, ApiKey);
                return request;
            });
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
            return ExecuteWithRateLimitAndRetry(() =>
            {
                if (useSignature)
                {
                    request.AddOrUpdateHeader(KeyHeader, ApiKey);

                    if (body != null)
                    {
                        // Remove the old 'signature' before generating a new authenticated token
                        body.Remove("signature");

                        body["recvWindow"] = RecvWindowMs;
                        body["timestamp"] = GetNonce();
                        var unsignedPayload = ToEncodedQueryString(body);
                        var signature = AuthenticationToken(unsignedPayload);
                        body["signature"] = signature;

                        request.AddOrUpdateParameter("application/x-www-form-urlencoded", Encoding.UTF8.GetBytes($"{unsignedPayload}&signature={signature}"), ParameterType.RequestBody);
                    }
                    else
                    {
                        var recvWindow = RecvWindowMs.ToStringInvariant();
                        var nonce = GetNonce().ToStringInvariant();
                        var queryString = $"recvWindow={recvWindow}&timestamp={nonce}";

                        request.AddOrUpdateParameter("recvWindow", recvWindow, ParameterType.QueryString);
                        request.AddOrUpdateParameter("timestamp", nonce, ParameterType.QueryString);
                        request.AddOrUpdateParameter("signature", AuthenticationToken(queryString), ParameterType.QueryString);
                    }
                }

                return request;
            });
        }

        private IRestResponse ExecuteWithRateLimitAndRetry(Func<IRestRequest> prepareRequest)
        {
            const int maxAttempts = 10;
            var attempts = 0;
            IRestResponse response;

            do
            {
                WaitForRestRateLimit();
                var request = prepareRequest();
                response = ExecuteRestClientRequest(request);

                // Retry on HTTP 429 (Too Many Requests), with exponential backoff using WaitOne as an additional safeguard.
            } while (++attempts < maxAttempts && (int)response.StatusCode == 429 && !WaitRetryDelay(attempts));

            return response;
        }

        /// <summary>
        /// Acquires a slot from the REST rate limiter if configured.
        /// </summary>
        protected virtual void WaitForRestRateLimit()
        {
            if (_restRateLimiter != null && !_restRateLimiter.WaitToProceed(TimeSpan.Zero))
            {
                Log.Trace("Brokerage.OnMessage(): " + new BrokerageMessageEvent(BrokerageMessageType.Warning, "RateLimit",
                    "The API request has been rate limited. To avoid this message, please reduce the frequency of API calls."));

                _restRateLimiter.WaitToProceed();
            }
        }

        /// <summary>
        /// Waits for the HTTP 429 retry backoff delay. Returns true if cancelled.
        /// </summary>
        protected virtual bool WaitRetryDelay(int attempt)
        {
            return _cancellationToken.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(1 * attempt));
        }

        /// <summary>
        /// Dispatches a prepared REST request over the underlying <see cref="IRestClient"/>.
        /// Virtual so unit tests can intercept wire requests without bypassing rate-limiting or signing.
        /// </summary>
        protected virtual IRestResponse ExecuteRestClientRequest(IRestRequest request)
        {
            return _restClient.Execute(request);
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
        protected virtual long GetNonce()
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
