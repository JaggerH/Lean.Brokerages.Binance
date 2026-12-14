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

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using Newtonsoft.Json;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;
using Order = QuantConnect.Orders.Order;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Classic Portfolio Margin: one account, one <c>/papi/v1</c> prefix, two products routed by
    /// <see cref="SecurityType"/> — <c>margin/*</c> for the spot pair (cross margin, borrowing left
    /// to the venue via <c>AUTO_BORROW_REPAY</c>) and <c>um/*</c> for the USDⓈ-M perpetual.
    /// </summary>
    /// <remarks>
    /// papi serves NO market data and no exchangeInfo, so public reads go to the spot and futures
    /// hosts by absolute URL. Every base-class member that builds a path off <see cref="ApiPrefix"/>
    /// is overridden here; a call that fell through would hit a papi path that does not exist.
    /// Anything asked without a product is refused rather than routed to a default one.
    /// </remarks>
    public class BinancePortfolioMarginRestApiClient : BinanceBaseRestApiClient
    {
        private readonly string _spotApiUrl;
        private readonly string _futuresApiUrl;

        public BinancePortfolioMarginRestApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
            string apiKey, string apiSecret, string papiUrl, string spotApiUrl, string futuresApiUrl, RateGate restRateLimiter)
            : base(symbolMapper, securityProvider, apiKey, apiSecret, papiUrl, restRateLimiter)
        {
            _spotApiUrl = (string.IsNullOrWhiteSpace(spotApiUrl) ? "https://api.binance.com" : spotApiUrl).TrimEnd('/');
            _futuresApiUrl = (string.IsNullOrWhiteSpace(futuresApiUrl) ? "https://fapi.binance.com" : futuresApiUrl).TrimEnd('/');
        }

        protected override string ApiPrefix => "/papi/v1";
        protected override string WsPrefix => "/papi/v1";
        protected override string UserDataStreamEndpoint => $"{WsPrefix}/listenKey";

        /// <summary>margin/myTrades needs a symbol; asking per symbol on both products is the one safe shape.</summary>
        protected internal override bool AccountTradesRequireSymbol => true;

        /// <summary>papi product segment for a security type. Throws for anything this client does not carry.</summary>
        internal static string ProductOf(SecurityType securityType) => securityType switch
        {
            SecurityType.Crypto => "margin",
            SecurityType.CryptoFuture => "um",
            _ => throw new NotSupportedException($"{nameof(BinancePortfolioMarginRestApiClient)}: {securityType} is not a Portfolio Margin product this client carries (margin + um only)")
        };

        private static string ProductOf(SecurityType? securityType)
        {
            if (securityType == null)
            {
                throw new ArgumentException($"{nameof(BinancePortfolioMarginRestApiClient)}: a product is required — the same symbol names a spot pair and a perpetual here, so an untyped call cannot be routed.");
            }
            return ProductOf(securityType.Value);
        }

        protected override string ResolveOrderEndpoint(Order order) => $"{ProductOf(order.SecurityType)}/order";
        protected override string OrderQueryEndpointFor(SecurityType? securityType) => $"{ProductOf(securityType)}/order";
        protected override string AccountTradesEndpointFor(SecurityType? securityType) =>
            securityType == SecurityType.CryptoFuture ? "um/userTrades" : $"{ProductOf(securityType)}/myTrades";
        protected override TimeSpan MaxAccountTradesWindowFor(SecurityType? securityType) =>
            ProductOf(securityType) == "um" ? TimeSpan.FromDays(7) : TimeSpan.FromHours(24);

        protected override string GetBaseDataEndpoint(SecurityType? securityType) =>
            ProductOf(securityType) == "um" ? $"{_futuresApiUrl}/fapi/v1" : $"{_spotApiUrl}/api/v3";
        protected override string GetBaseDataEndpoint() =>
            throw new NotSupportedException($"{nameof(BinancePortfolioMarginRestApiClient)}: public data needs a product; use the typed overload.");
        protected override string TickerPriceChangeStatisticsEndpoint => $"{_spotApiUrl}/api/v3/ticker/24hr";
        protected override string ExchangeInfoEndpoint => $"{_spotApiUrl}/api/v3/exchangeInfo";

        /// <summary>Spot exchangeInfo — the base <see cref="GetExchangeInfo"/> already points at it.</summary>
        public virtual ExchangeInfo GetSpotExchangeInfo() => GetExchangeInfo();

        public virtual ExchangeInfo GetFuturesExchangeInfo()
        {
            var request = new RestRequest($"{_futuresApiUrl}/fapi/v1/exchangeInfo", Method.GET);
            var response = ExecuteRestRequest(request);
            if (response.StatusCode != HttpStatusCode.OK || string.IsNullOrEmpty(response.Content))
            {
                Log.Error($"{nameof(BinancePortfolioMarginRestApiClient)}.GetFuturesExchangeInfo(): [{(int)response.StatusCode}] {response.StatusDescription} {response.ErrorMessage}");
                return null;
            }
            return JsonConvert.DeserializeObject<ExchangeInfo>(response.Content);
        }

        /// <summary>
        /// Gets settled funding rate history for a UM perpetual contract via the configured public
        /// futures host (<c>{_futuresApiUrl}/fapi/v1/fundingRate</c>), never <c>papi.binance.com</c>.
        /// Returns records ordered newest-first.
        /// </summary>
        public virtual List<FundingRateRecord> GetFundingRateHistory(string brokerageSymbol, int limit = 100)
        {
            return GetFundingRateHistoryCore($"{_futuresApiUrl}/fapi/v1", brokerageSymbol, limit);
        }

        /// <summary>
        /// Gets 1-minute premium index history for a UM perpetual contract via the configured public
        /// futures host (<c>{_futuresApiUrl}/fapi/v1/premiumIndexKlines</c>), never <c>papi.binance.com</c>.
        /// Returns records strictly within <c>(startUtc, endUtc]</c>, oldest-first.
        /// </summary>
        public virtual List<PremiumRecord> GetPremiumHistory(string brokerageSymbol, DateTime startUtc, DateTime endUtc)
        {
            return GetPremiumHistoryCore($"{_futuresApiUrl}/fapi/v1", brokerageSymbol, startUtc, endUtc);
        }

        protected override JsonConverter CreateAccountConverter() =>
            throw new NotSupportedException($"{nameof(BinancePortfolioMarginRestApiClient)}: /papi/v1/account is not balance-shaped; use GetPortfolioMarginAccount / GetBalances.");
        public override AccountInformation GetAccountInformation() =>
            throw new NotSupportedException($"{nameof(BinancePortfolioMarginRestApiClient)}: use GetPortfolioMarginAccount / GetBalances.");

        /// <summary>
        /// Ensures the UM perpetual symbol's leverage is configured (default 5x) before placing
        /// non-reduce-only UM futures orders via <c>/papi/v1/um/leverage</c>. Never called for Spot Margin orders.
        /// </summary>
        protected override void EnsureFuturesLeverage(Order order, string brokerageSymbol)
        {
            if (order?.SecurityType != SecurityType.CryptoFuture)
            {
                return;
            }

            EnsureFuturesLeverageCore(order, brokerageSymbol, $"{ApiPrefix}/um/leverage");
        }

        protected override IDictionary<string, object> CreateOrderBody(Order order)
        {
            if (order is StopMarketOrder || order is StopLimitOrder)
            {
                throw new NotSupportedException($"{nameof(BinancePortfolioMarginRestApiClient)}: {order.Type} routes through papi's conditional endpoints, which this client does not carry (limit / market only).");
            }

            var body = CreateOrderBodyCore(order);
            if (order.SecurityType == SecurityType.CryptoFuture)
            {
                body["positionSide"] = "BOTH";
                // UM has no LIMIT_MAKER type; post-only there is a LIMIT with timeInForce GTX
                // (good till crossing). The spot body keeps LIMIT_MAKER.
                ApplyFuturesPostOnly(body);
            }
            else
            {
                // Borrowing and repayment are the venue's job; the sell leg of a short spot pair is
                // just a sell with this flag. RESULT so the ack carries status/executedQty like um does.
                body["sideEffectType"] = "AUTO_BORROW_REPAY";
                body["newOrderRespType"] = "RESULT";
            }
            return body;
        }

        public override IEnumerable<OpenOrder> GetOpenOrders()
        {
            var margin = GetOpenOrders("margin/openOrders").ToList();
            foreach (var order in margin) { order.SecurityType = SecurityType.Crypto; }
            var um = GetOpenOrders("um/openOrders").ToList();
            foreach (var order in um) { order.SecurityType = SecurityType.CryptoFuture; }
            return margin.Concat(um);
        }

        public override BalanceEntry[] GetCashBalance() =>
            GetBalances().Where(b => b.Amount != 0 || b.CrossMarginBorrowed != 0 || b.UmWalletBalance != 0).ToArray<BalanceEntry>();

        public PortfolioMarginBalance[] GetBalances()
        {
            var response = ExecuteRestRequestWithSignature(new RestRequest($"{ApiPrefix}/balance", Method.GET));
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"{nameof(BinancePortfolioMarginRestApiClient)}.GetBalances: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }
            return JsonConvert.DeserializeObject<PortfolioMarginBalance[]>(response.Content) ?? Array.Empty<PortfolioMarginBalance>();
        }

        public PortfolioMarginAccount GetPortfolioMarginAccount()
        {
            var response = ExecuteRestRequestWithSignature(new RestRequest($"{ApiPrefix}/account", Method.GET));
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"{nameof(BinancePortfolioMarginRestApiClient)}.GetPortfolioMarginAccount: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }
            return JsonConvert.DeserializeObject<PortfolioMarginAccount>(response.Content);
        }

        public UmPositionRisk[] GetUmPositions()
        {
            var response = ExecuteRestRequestWithSignature(new RestRequest($"{ApiPrefix}/um/positionRisk", Method.GET));
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"{nameof(BinancePortfolioMarginRestApiClient)}.GetUmPositions: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, ErrorMessage: {response.ErrorMessage}");
            }
            return JsonConvert.DeserializeObject<UmPositionRisk[]>(response.Content) ?? Array.Empty<UmPositionRisk>();
        }

        public override List<Holding> GetAccountHoldings()
        {
            return GetUmPositions()
                .Where(p => p.PositionAmt != 0)
                .Select(p => new Holding
                {
                    Symbol = SymbolMapper.GetLeanSymbol(p.Symbol, SecurityType.CryptoFuture, Market.Binance),
                    AveragePrice = p.EntryPrice,
                    Quantity = p.PositionAmt
                })
                .ToList();
        }

        /// <summary>UM position mode. Hedge mode would reject every <c>positionSide=BOTH</c> order.</summary>
        public virtual bool IsDualSidePosition()
        {
            var response = ExecuteRestRequestWithSignature(new RestRequest($"{ApiPrefix}/um/positionSide/dual", Method.GET));
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"{nameof(BinancePortfolioMarginRestApiClient)}.IsDualSidePosition: request failed: [{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}");
            }
            return Newtonsoft.Json.Linq.JObject.Parse(response.Content).Value<bool>("dualSidePosition");
        }
    }
}
