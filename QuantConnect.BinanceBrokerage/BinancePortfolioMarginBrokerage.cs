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
using QuantConnect.Brokerages.Binance.Constants;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Packets;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Util;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance classic Portfolio Margin: one account carrying the spot pair (cross margin) and the
    /// USDⓈ-M perpetual under one <c>binance</c> market key, so both legs of a spot-perp pair live in
    /// one composite venue with one margin pool — the same shape as OKX.
    /// </summary>
    /// <remarks>
    /// Trading and the user data stream go through <see cref="BinancePortfolioMarginRestApiClient"/>
    /// (<c>/papi/v1</c>, <c>wss://fstream.binance.com/pm/ws/&lt;key&gt;</c>). papi serves no market
    /// data, so this instance opens TWO public streams — spot and futures — each tagged with its
    /// product, because the same <c>BTCUSDT</c> arrives on both. Coin-margined reports are refused.
    /// </remarks>
    [BrokerageFactory(typeof(BinancePortfolioMarginBrokerageFactory))]
    public class BinancePortfolioMarginBrokerage : BinanceBrokerage, IStructuralRejectionSource
    {
        private static readonly SecurityType[] Products = { SecurityType.Crypto, SecurityType.CryptoFuture };

        private string _spotWsUrl;
        private string _futuresWsUrl;
        private string _spotApiUrl;
        private string _futuresApiUrl;

        private Dictionary<TickType, DataQueueHandlerSubscriptionManager> _spotManagers;
        private Dictionary<TickType, DataQueueHandlerSubscriptionManager> _futuresManagers;
        private bool _positionModeVerified;

        public BinancePortfolioMarginBrokerage() : base(Market.Binance)
        {
        }

        public BinancePortfolioMarginBrokerage(string apiKey, string apiSecret, string papiUrl, string pmWsUrl,
            string spotApiUrl, string spotWsUrl, string futuresApiUrl, string futuresWsUrl,
            IAlgorithm algorithm, IDataAggregator aggregator, LiveNodePacket job)
            : base(Market.Binance)
        {
            _spotApiUrl = spotApiUrl;
            _spotWsUrl = spotWsUrl;
            _futuresApiUrl = futuresApiUrl;
            _futuresWsUrl = futuresWsUrl;
            // dataWsUrl == orderWsUrl selects StandardListenKey, and Connect() appends "/{listenKey}".
            Initialize(pmWsUrl, pmWsUrl, papiUrl, apiKey, apiSecret, algorithm, aggregator, job, Market.Binance);
        }

        protected override void SetJobInit(LiveNodePacket job, IDataAggregator aggregator)
        {
            var missing = new List<string>();
            string Read(string key)
            {
                if (job.BrokerageData.TryGetValue(key, out var value))
                {
                    return value;
                }
                missing.Add(key);
                return null;
            }

            _spotApiUrl = Read(BinancePortfolioMarginBrokerageFactory.SpotApiUrlKey);
            _spotWsUrl = Read(BinancePortfolioMarginBrokerageFactory.SpotWsUrlKey);
            _futuresApiUrl = Read(BinancePortfolioMarginBrokerageFactory.FuturesApiUrlKey);
            _futuresWsUrl = Read(BinancePortfolioMarginBrokerageFactory.FuturesWsUrlKey);
            var pmWsUrl = Read(BinancePortfolioMarginBrokerageFactory.PmWsUrlKey);
            var papiUrl = Read(BinancePortfolioMarginBrokerageFactory.PmApiUrlKey);
            var apiKey = Read("binance-api-key");
            var apiSecret = Read("binance-api-secret");
            if (missing.Count != 0)
            {
                throw new ArgumentException($"{nameof(BinancePortfolioMarginBrokerage)}: job BrokerageData is missing {string.Join(", ", missing)}");
            }

            Initialize(pmWsUrl, pmWsUrl, papiUrl, apiKey, apiSecret, null, aggregator, job, Market.Binance);
        }

        protected override IReadOnlyCollection<SecurityType> SupportedSecurityTypes => Products;
        protected override SecurityType GetSupportedSecurityType() => SecurityType.Crypto;

        internal IReadOnlyCollection<SecurityType> ProductsForTest => SupportedSecurityTypes;
        internal bool CanSubscribeForTest(Symbol symbol) => CanSubscribe(symbol);
        internal bool ShouldHandleForTest(Execution execution) => ShouldHandleExecution(execution);

        protected override bool ShouldHandleExecution(Execution execution)
        {
            if (execution.SecurityType == SecurityType.CryptoFuture &&
                !string.Equals(execution.FuturesType, "UM", StringComparison.OrdinalIgnoreCase))
            {
                Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}: dropped a {execution.FuturesType ?? "(no fs)"} futures report " +
                          $"for {execution.Symbol} (order {execution.OrderId}) — this instance carries UM only. A coin-margined " +
                          "position on this account is invisible to the engine; close it by hand or extend the client.");
                return false;
            }
            return true;
        }

        protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
            string restApiUrl, string apiKey, string apiSecret, RateGate rateGate)
        {
            restApiUrl ??= Config.Get("binance-pm-api-url", "https://papi.binance.com");
            return new BinancePortfolioMarginRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret,
                restApiUrl, _spotApiUrl ?? "https://api.binance.com", _futuresApiUrl ?? "https://fapi.binance.com", rateGate);
        }

        /// <summary>papi: 6000 weight / minute per IP. 1000 per 10 s keeps a wide margin under it.</summary>
        protected override RateGate GetRateLimiter(DeploymentTarget deploymentTarget)
        {
            var maxRequests = deploymentTarget == DeploymentTarget.CloudPlatform ? 300 : 1000;
            return new RateGate(maxRequests, TimeSpan.FromSeconds(10));
        }

        /// <summary>Both products' trading rules, each from its own public host.</summary>
        protected override void SyncSymbolProperties()
        {
            if (ApiClient is not BinancePortfolioMarginRestApiClient client)
            {
                return;
            }
            try
            {
                var spot = client.GetSpotExchangeInfo();
                if (spot?.Symbols == null || spot.Symbols.Length == 0)
                {
                    Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.SyncSymbolProperties(): could not fetch spot exchangeInfo - spot trading rules were NOT synced this run.");
                }
                else
                {
                    VenueSymbolPropertiesSync.Apply($"{MarketName}/{GetType().Name}/spot", BinanceExchangeInfoParser.ParseSpot(MarketName, spot));
                }

                var futures = client.GetFuturesExchangeInfo();
                if (futures?.Symbols == null || futures.Symbols.Length == 0)
                {
                    Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.SyncSymbolProperties(): could not fetch futures exchangeInfo - perpetual trading rules were NOT synced this run.");
                }
                else
                {
                    VenueSymbolPropertiesSync.Apply($"{MarketName}/{GetType().Name}/um", BinanceExchangeInfoParser.ParseFutures(MarketName, futures));
                }
            }
            catch (Exception exception)
            {
                Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.SyncSymbolProperties(): {exception.Message} - trading rules were NOT synced this run.");
            }
        }

        private protected override Dictionary<TickType, DataQueueHandlerSubscriptionManager> CreateSubscriptionManager(
            string dataWsUrl, int maximumWebSocketConnections, Dictionary<Symbol, int> symbolWeights,
            int maximumSymbolsPerConnection, Func<SecurityType, Action<WebSocketMessage>> onDataMessageFor)
        {
            // dataWsUrl here is the PM user stream, useless for market data; the two public hosts
            // come from the factory. Spot: one combined trade+bookTicker channel per symbol.
            // Futures: aggTrade and bookTicker are separate channels on the same host.
            var spot = new BrokerageMultiWebSocketSubscriptionManager(
                _spotWsUrl, maximumSymbolsPerConnection, maximumWebSocketConnections, symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                (ws, s) => Send(ws, s, (bs, id) => new TradeAndQuoteChannelSubscribeRequest(id, bs, TradeChannels.SpotTradeChannelName)),
                (ws, s) => Send(ws, s, (bs, id) => new TradeAndQuoteChannelUnsubscribeRequest(id, bs, TradeChannels.SpotTradeChannelName)),
                onDataMessageFor(SecurityType.Crypto), new TimeSpan(23, 45, 0));

            var futuresTrade = new BrokerageMultiWebSocketSubscriptionManager(
                _futuresWsUrl, maximumSymbolsPerConnection, maximumWebSocketConnections, symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                (ws, s) => Send(ws, s, (bs, id) => new TradeChannelSubscribeRequest(id, bs, TradeChannels.FutureTradeChannelName)),
                (ws, s) => Send(ws, s, (bs, id) => new TradeChannelUnsubscribeRequest(id, bs, TradeChannels.FutureTradeChannelName)),
                onDataMessageFor(SecurityType.CryptoFuture), new TimeSpan(23, 45, 0));

            var futuresQuote = new BrokerageMultiWebSocketSubscriptionManager(
                _futuresWsUrl, maximumSymbolsPerConnection, maximumWebSocketConnections, symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                (ws, s) => Send(ws, s, (bs, id) => new QuoteChannelSubscribeRequest(id, bs)),
                (ws, s) => Send(ws, s, (bs, id) => new QuoteChannelUnsubscribeRequest(id, bs)),
                onDataMessageFor(SecurityType.CryptoFuture), new TimeSpan(23, 45, 0));

            _spotManagers = new() { [TickType.Trade] = spot, [TickType.Quote] = spot };
            _futuresManagers = new() { [TickType.Trade] = futuresTrade, [TickType.Quote] = futuresQuote };
            // The base class keeps one dictionary keyed by tick type; it gets the spot pair and
            // ResolveSubscriptionManager below picks the futures pair for perpetual symbols.
            return _spotManagers;
        }

        /// <summary>Same symbol string on two products: the config's SecurityType decides the stream.</summary>
        protected override DataQueueHandlerSubscriptionManager ResolveSubscriptionManager(SubscriptionDataConfig dataConfig)
        {
            var managers = dataConfig.Symbol.SecurityType == SecurityType.CryptoFuture ? _futuresManagers : _spotManagers;
            return managers != null && managers.TryGetValue(dataConfig.TickType, out var manager) ? manager : null;
        }

        /// <summary>
        /// Refuses to connect an account in hedge mode: every <c>positionSide=BOTH</c> order would be
        /// rejected with -4061. A configuration problem is reported as one, not worked around.
        /// </summary>
        public override void Connect()
        {
            // Once only. The daily reconnect (_reconnectTimer) comes back through here, and a
            // transient papi error inside IsDualSidePosition() would throw into a Timer callback -
            // swallowed, user stream left closed, nothing logged. Position mode is account
            // configuration; verifying it at startup is enough.
            if (!_positionModeVerified && ApiClient is BinancePortfolioMarginRestApiClient client)
            {
                if (client.IsDualSidePosition())
                {
                    throw new InvalidOperationException($"{nameof(BinancePortfolioMarginBrokerage)}: the UM position mode of this account is " +
                        "hedge (dualSidePosition=true); this brokerage places one-way (positionSide=BOTH) orders only. " +
                        "Switch the account to one-way position mode and restart.");
                }
                _positionModeVerified = true;
            }
            // Explicit, not left to the base: touching ApiClient above forced the lazy client, which
            // opened the user stream, so base.Connect() sees IsConnected and returns before its own
            // SyncSymbolProperties() call. The sync must happen before any Security is built.
            SyncSymbolProperties();
            base.Connect();
        }

        /// <summary>The base disposes only the dictionary it was handed (spot); the futures pair is ours to close.</summary>
        public override void Dispose()
        {
            if (_futuresManagers != null)
            {
                foreach (var manager in _futuresManagers.Values.Distinct())
                {
                    manager.DisposeSafely();
                }
            }
            base.Dispose();
        }

        /// <summary>
        /// One sweep off papi: balances (<c>/balance</c>), UM positions (<c>/um/positionRisk</c>),
        /// then the account-level margin (<c>/account</c>). The base sweep stamps
        /// <c>positions-snapshot</c> / <c>account-poll</c> only when the first two both succeed,
        /// and the margin write is inside its own catch so its failure cannot cost the stamps.
        /// </summary>
        protected override List<Holding> SweepAccountWithMargin(BinanceBaseRestApiClient apiClient)
        {
            if (apiClient is not BinancePortfolioMarginRestApiClient client)
            {
                return base.SweepAccountWithMargin(apiClient);
            }

            PortfolioMarginBalance[] balances = null;
            return SweepAccount(
                () =>
                {
                    balances = client.GetBalances();
                    return balances.Where(b => b.Amount != 0 || b.CrossMarginBorrowed != 0 || b.UmWalletBalance != 0).ToArray<BalanceEntry>();
                },
                client.GetAccountHoldings,
                () => WritePortfolioMarginMargin(client.GetPortfolioMarginAccount(), balances));
        }

        /// <summary>
        /// Writes the account-level margin slot from <c>/papi/v1/account</c>. Every figure is the
        /// venue's own USD number — nothing is derived. <c>MaintenanceMarginRate</c> carries
        /// <c>uniMMR</c>, a LEVEL (falls toward the liquidation line), not a percentage: the same
        /// caveat as the cross-margin write. <c>TotalLiability</c> is what the account owes:
        /// cross-margin borrow plus any UM wallet under zero, summed per asset. Assets other than the
        /// account currency are counted at face value only when nothing is owed in them; owing a
        /// non-USDT asset drops the write rather than pricing it here (the composite layer then
        /// falls back to its own estimate).
        /// Nothing is written when <c>totalAvailableBalance</c> or <c>actualEquity</c> is absent:
        /// a fresh zero would silently close the venue.
        /// </summary>
        internal void WritePortfolioMarginMargin(PortfolioMarginAccount account, PortfolioMarginBalance[] balances)
        {
            if (account?.TotalAvailableBalance == null || account.ActualEquity == null)
            {
                Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.WritePortfolioMarginMargin(): {MarketName} /papi/v1/account " +
                          "reply lacks totalAvailableBalance or actualEquity; margin slot left as it was.");
                return;
            }

            var liability = 0m;
            foreach (var row in balances ?? Array.Empty<PortfolioMarginBalance>())
            {
                var owed = row.CrossMarginBorrowed + row.CrossMarginInterest + Math.Max(0m, -row.UmWalletBalance);
                if (owed == 0m)
                {
                    continue;
                }
                if (!string.Equals(row.Asset, "USDT", StringComparison.OrdinalIgnoreCase))
                {
                    Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.WritePortfolioMarginMargin(): {MarketName} owes {owed} {row.Asset}; " +
                              "liability in a non-USDT asset is not priced here, margin slot left as it was.");
                    return;
                }
                liability += owed;
            }

            BrokerageDataService.Instance.UpdateMargin(MarketName, new BrokerageDataService.AccountMarginData
            {
                TotalEquity = account.ActualEquity.Value,
                MarginBalance = account.AccountEquity ?? account.ActualEquity.Value,
                AvailableMargin = account.TotalAvailableBalance.Value,
                InitialMarginUsed = account.AccountInitialMargin ?? 0m,
                MaintenanceMarginUsed = account.AccountMaintMargin ?? 0m,
                MaintenanceMarginRate = account.UniMmr ?? 0m,
                TotalLiability = liability,
                VenueTimeUtc = account.UpdateTime > 0 ? Time.UnixMillisecondTimeStampToDateTime(account.UpdateTime) : DateTime.UtcNow
            });
        }

        /// <summary>
        /// Rejection codes that will not clear on retry, in the form they appear in the papi error
        /// body (<c>{"code":-4061,...}</c>) that <c>PlaceOrder</c> puts on the order event. Everything
        /// else is bounded by the risk model's retry budget (10 rejections, then the leg is blocked).
        /// </summary>
        public IReadOnlyCollection<string> StructuralRejectionKeywords { get; } = new[]
        {
            "\"code\":-1121", // Invalid symbol - not a product on this account
            "\"code\":-4061", // Order's position side does not match user's setting - hedge mode
            "\"code\":-2022", // ReduceOnly Order is rejected - nothing to reduce
        };
    }
}
