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
using QuantConnect.Securities;
using QuantConnect.Brokerages.Binance.Converters;
using System.Collections.Generic;
using QuantConnect.Brokerages.Binance.Messages;
using RestSharp;
using System.Net;
using System;
using System.Linq;
using QuantConnect.Util;
using QuantConnect.Orders;
using QuantConnect.Interfaces;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Brokerages.Binance.Constants;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance USDT Futures REST API implementation
    /// </summary>
    public class BinanceFuturesRestApiClient : BinanceBaseRestApiClient
    {
        /// <summary>
        /// The API endpoint prefix for Binance Futures API version 1.
        /// </summary>
        private const string _prefix = "/fapi/v1";

        /// <summary>
        /// The API endpoint prefix for Binance Futures API version 2.
        /// </summary>
        private const string _prefixV2 = "/fapi/v2";

        /// <summary>
        /// Order types that require algorithmic order handling.
        /// </summary>
        private static readonly HashSet<OrderType> _algoOrderTypes =
        [
            OrderType.StopLimit,
            OrderType.StopMarket
        ];

        protected override JsonConverter CreateAccountConverter() => new FuturesAccountConverter();

        /// <summary>
        /// The Api prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected override string ApiPrefix => _prefix;

        /// <summary>USD-M: /fapi/v1/exchangeInfo; COIN-M inherits with its own prefix (/dapi/v1).</summary>
        protected override string ExchangeInfoEndpoint => $"{ApiPrefix}/exchangeInfo";

        /// <summary>
        /// The websocket prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected override string WsPrefix => _prefix;

        /// <summary>
        /// The user data stream endpoint
        /// </summary>
        protected override string UserDataStreamEndpoint => $"{WsPrefix}/listenKey";

        /// <summary>
        /// Futures names the account trade list <c>userTrades</c>, not <c>myTrades</c>.
        /// </summary>
        protected override string AccountTradesEndpoint => "userTrades";

        /// <summary>
        /// Futures answers <c>userTrades</c> without a symbol: one call covers the whole account.
        /// </summary>
        /// <remarks>
        /// Measured against demo with real credentials, on both <c>/fapi/v1</c> and <c>/dapi/v1</c>
        /// (<c>demo-fapi.binance.com</c> / <c>demo-dapi.binance.com</c> take the same demo
        /// credentials as spot). See <see cref="BinanceBaseRestApiClient.AccountTradesRequireSymbol"/>
        /// for the two controls that rule out "the parameter was silently ignored".
        ///
        /// Inherited by <see cref="BinanceCoinFuturesRestApiClient"/>, which subclasses this.
        /// </remarks>
        protected internal override bool AccountTradesRequireSymbol => false;

        /// <summary>
        /// Futures allows a 7-day account-trades window, not spot's 24 hours.
        /// </summary>
        /// <remarks>
        /// Measured: a 30-day symbol-less request is refused with
        /// <c>-4165 Maximum time interval is 7 days</c>. Exceeding the cap is an error, so this must
        /// not be raised further; it is widened from the inherited 24 hours only because 7 days is
        /// what this endpoint actually accepts, and asking in 24-hour slices would issue seven times
        /// the requests for the same answer.
        /// </remarks>
        protected override TimeSpan MaxAccountTradesWindow => TimeSpan.FromDays(7);

        protected override string GetBaseDataEndpoint() => ApiPrefix;

        /// <summary>
        /// Create a new instance
        /// </summary>
        public BinanceFuturesRestApiClient(
            ISymbolMapper symbolMapper,
            ISecurityProvider securityProvider,
            string apiKey,
            string apiSecret,
            string restApiUrl,
            RateGate restRateLimiter
            )
            : base(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, restRateLimiter)
        {
        }

        /// <summary>
        /// Gets all open positions
        /// </summary>
        /// <returns>The list of all account holdings</returns>
        public override List<Holding> GetAccountHoldings()
        {
            return GetAccountHoldings(_prefixV2);
        }

        public override BalanceEntry[] GetCashBalance()
        {
            return GetCashBalance(_prefixV2) ?? [];
        }

        /// <summary>
        /// Gets all orders not yet closed
        /// </summary>
        /// <returns>All open orders</returns>
        public override IEnumerable<Messages.OpenOrder> GetOpenOrders()
        {
            return base.GetOpenOrders().Concat(GetOpenOrders(AlgoOrderEndpoints.OpenOrders));
        }

        /// <summary>
        /// Gets the full futures account snapshot (<c>GET /fapi/v2/account</c> for USD-M Futures),
        /// including balances, positions, and account-level margin totals.
        /// </summary>
        public virtual FuturesAccountInformation GetFuturesAccountInformation()
        {
            return GetFuturesAccountInformation(_prefixV2);
        }

        /// <summary>
        /// Gets the full futures account snapshot for the specified API prefix
        /// (<c>/fapi/v2/account</c> for USD-M or <c>/dapi/v1/account</c> for Coin-M).
        /// </summary>
        protected FuturesAccountInformation GetFuturesAccountInformation(string apiPrefix)
        {
            var request = new RestRequest($"{apiPrefix}/account", Method.GET);

            var response = ExecuteRestRequestWithSignature(request);
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceBrokerage.GetFuturesAccountInformation: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<FuturesAccountInformation>(response.Content, new FuturesAccountConverter());
        }

        /// <summary>
        /// Retrieves the current account holdings for a specified API prefix from the Binance brokerage.
        /// </summary>
        /// <param name="apiPrefix">
        /// The API endpoint prefix to be used for the request, typically including the base URL and version.
        /// </param>
        /// <returns>
        /// A list of <see cref="Holding"/> objects representing the current positions with non-zero amounts.
        /// </returns>
        protected List<Holding> GetAccountHoldings(string apiPrefix)
        {
            return ToHoldings(GetFuturesAccountInformation(apiPrefix));
        }

        /// <summary>
        /// Converts non-zero futures positions from a <see cref="FuturesAccountInformation"/> reply into LEAN <see cref="Holding"/>s.
        /// </summary>
        internal List<Holding> ToHoldings(FuturesAccountInformation account)
        {
            if (account?.Positions == null)
            {
                return new List<Holding>();
            }

            return account.Positions
                .Where(p => p != null && p.PositionAmt != 0)
                .Select(x => new Holding
                {
                    Symbol = SymbolMapper.GetLeanSymbol(x.Symbol, SecurityType.CryptoFuture, Market.Binance),
                    AveragePrice = x.EntryPrice,
                    Quantity = x.PositionAmt,
                })
                .ToList();
        }

        /// <summary>
        /// Extracts non-zero asset balances (plus BNFCR) from a <see cref="FuturesAccountInformation"/> reply,
        /// matching <see cref="BinanceBaseRestApiClient.ToCashBalances"/>.
        /// </summary>
        internal static BalanceEntry[] ToCashBalances(FuturesAccountInformation account)
        {
            if (account?.Assets == null)
            {
                return Array.Empty<BalanceEntry>();
            }

            return account.Assets
                .Where(s => s != null && (s.Amount != 0 || string.Equals(s.Asset, "BNFCR", StringComparison.OrdinalIgnoreCase)))
                .Cast<BalanceEntry>()
                .ToArray();
        }

        /// <summary>
        /// Ensures the symbol's leverage is configured (default 5x) before placing non-reduce-only futures orders.
        /// Inherited by <see cref="BinanceCoinFuturesRestApiClient"/>, using <c>/fapi/v1/leverage</c> or <c>/dapi/v1/leverage</c>.
        /// </summary>
        protected override void EnsureFuturesLeverage(Orders.Order order, string brokerageSymbol)
        {
            EnsureFuturesLeverageCore(order, brokerageSymbol, $"{ApiPrefix}/leverage");
        }

        /// <summary>
        /// Resolves the REST endpoint used to place an order, selecting
        /// the algorithmic order endpoint when required.
        /// </summary>
        protected override string ResolveOrderEndpoint(Orders.Order order)
        {
            return IsAlgoOrder(order.Type)
                ? AlgoOrderEndpoints.Trade
                : base.ResolveOrderEndpoint(order);
        }

        /// <summary>
        /// Create account new order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        protected override IDictionary<string, object> CreateOrderBody(Orders.Order order)
        {
            var body = base.CreateOrderBody(order);

            if (IsAlgoOrder(order.Type))
            {
                body.RenameKey("stopPrice", "triggerPrice");
                body["algoType"] = "CONDITIONAL";
                return body;
            }

            ApplyFuturesPostOnly(body);
            return body;
        }

        /// <summary>
        /// Create account cancel order body payload
        /// </summary>
        /// <param name="order">Lean order</param>
        protected override IEnumerable<IDictionary<string, object>> CreateCancelOrderBody(Orders.Order order)
        {
            if (IsAlgoOrder(order.Type))
            {
                return CreateAlgoCancelOrderBody(order.BrokerId);
            }

            return base.CreateCancelOrderBody(order);
        }

        /// <summary>
        /// Creates cancel request payloads for orders.
        /// </summary>
        /// <param name="brokerageIds">The brokerage order identifiers.</param>
        private static IEnumerable<IDictionary<string, object>> CreateAlgoCancelOrderBody(List<string> brokerageIds)
        {
            foreach (var id in brokerageIds)
            {
                yield return new Dictionary<string, object>
                {
                    ["algoId"] = id
                };
            }
        }

        /// <summary>
        /// Determines whether the specified order type is algorithmic.
        /// </summary>
        private static bool IsAlgoOrder(OrderType type)
        {
            return _algoOrderTypes.Contains(type);
        }

        /// <summary>
        /// Gets settled funding rate history for a perpetual contract (public read-only endpoint).
        /// Calls <c>GET /fapi/v1/fundingRate</c> against the configured UM Futures base URL
        /// (compatible with both <c>fapi.binance.com</c> and <c>testnet.binancefuture.com</c>)
        /// and returns records ordered newest-first.
        /// </summary>
        public virtual List<FundingRateRecord> GetFundingRateHistory(string brokerageSymbol, int limit = 100)
        {
            return GetFundingRateHistoryCore(ApiPrefix, brokerageSymbol, limit);
        }

        /// <summary>
        /// Gets 1-minute premium index history for a perpetual contract (public read-only endpoint).
        /// Calls <c>GET /fapi/v1/premiumIndexKlines</c> against the configured UM Futures base URL,
        /// paginating forward and returning records strictly within <c>(startUtc, endUtc]</c>, oldest-first.
        /// </summary>
        public virtual List<PremiumRecord> GetPremiumHistory(string brokerageSymbol, DateTime startUtc, DateTime endUtc)
        {
            return GetPremiumHistoryCore(ApiPrefix, brokerageSymbol, startUtc, endUtc);
        }

        /// <summary>
        /// Algo/conditional orders route through <c>/algo</c> (see <see cref="ResolveOrderEndpoint"/>)
        /// which keys on <c>clientAlgoId</c>, not <c>newClientOrderId</c> — sending the standard
        /// parameter there would be silently ignored at best. Out of scope for the ledger for now.
        /// </summary>
        public override bool SupportsClientOrderId(OrderType orderType) => !IsAlgoOrder(orderType);
    }
}
