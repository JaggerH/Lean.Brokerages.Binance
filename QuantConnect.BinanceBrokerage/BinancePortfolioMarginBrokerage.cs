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
    public class BinancePortfolioMarginBrokerage : BinanceBrokerage, IStructuralRejectionSource, IFundingRateHistoryProvider
    {
        private static readonly SecurityType[] Products = { SecurityType.Crypto, SecurityType.CryptoFuture };

        private string _spotWsUrl;
        private string _futuresWsUrl;
        private string _spotApiUrl;
        private string _futuresApiUrl;

        private Dictionary<TickType, DataQueueHandlerSubscriptionManager> _spotManagers;
        private Dictionary<TickType, DataQueueHandlerSubscriptionManager> _futuresManagers;
        private bool _positionModeVerified;

        /// <summary>
        /// Owed assets that could not be priced, reported once per asset per run: a standing
        /// condition repeated every sweep would bury the events worth reading.
        /// </summary>
        private readonly HashSet<string> _unpricedLiabilityLogged = new(StringComparer.Ordinal);
        private readonly object _unpricedLiabilityLock = new();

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
        protected override bool PublishesSpotFreeCash => false;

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
            if (string.IsNullOrWhiteSpace(restApiUrl))
            {
                restApiUrl = Config.Get(BinancePortfolioMarginBrokerageFactory.PmApiUrlKey, "https://papi.binance.com");
            }

            var spotApiUrl = string.IsNullOrWhiteSpace(_spotApiUrl)
                ? Config.Get(BinancePortfolioMarginBrokerageFactory.SpotApiUrlKey, "https://api.binance.com")
                : _spotApiUrl;
            var futuresApiUrl = string.IsNullOrWhiteSpace(_futuresApiUrl)
                ? Config.Get(BinancePortfolioMarginBrokerageFactory.FuturesApiUrlKey, "https://fapi.binance.com")
                : _futuresApiUrl;

            return new BinancePortfolioMarginRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret,
                restApiUrl, spotApiUrl, futuresApiUrl, rateGate);
        }

        /// <summary>
        /// <see cref="IFundingRateHistoryProvider"/> implementation: fetches settled funding rate history
        /// (newest first) for UM perpetual contracts via the configured public futures host (never papi).
        /// Non-perpetual symbols (including spot) return an empty list.
        /// </summary>
        public List<FundingRateRecord> GetFundingRateHistory(Symbol symbol, int limit = 100)
        {
            if (symbol == null || symbol.SecurityType != SecurityType.CryptoFuture ||
                !string.Equals(symbol.ID.Market, MarketName, StringComparison.OrdinalIgnoreCase))
            {
                return new List<FundingRateRecord>();
            }

            try
            {
                var brokerageSymbol = GetSymbolMapper().GetBrokerageSymbol(symbol);
                if (GetPublicApiClient() is BinancePortfolioMarginRestApiClient pmClient)
                {
                    return pmClient.GetFundingRateHistory(brokerageSymbol, limit);
                }

                return new List<FundingRateRecord>();
            }
            catch (Exception ex)
            {
                Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.GetFundingRateHistory({symbol}): {ex.Message}");
                return new List<FundingRateRecord>();
            }
        }

        /// <summary>
        /// <see cref="IFundingRateHistoryProvider"/> implementation: fetches minute-level premium index
        /// history in <c>(startUtc, endUtc]</c> (oldest first) for UM perpetual contracts via the configured
        /// public futures host (never papi). Non-perpetual symbols return an empty list.
        /// </summary>
        public List<PremiumRecord> GetPremiumHistory(Symbol symbol, DateTime startUtc, DateTime endUtc)
        {
            if (symbol == null || symbol.SecurityType != SecurityType.CryptoFuture ||
                !string.Equals(symbol.ID.Market, MarketName, StringComparison.OrdinalIgnoreCase))
            {
                return new List<PremiumRecord>();
            }

            try
            {
                var brokerageSymbol = GetSymbolMapper().GetBrokerageSymbol(symbol);
                if (GetPublicApiClient() is BinancePortfolioMarginRestApiClient pmClient)
                {
                    return pmClient.GetPremiumHistory(brokerageSymbol, startUtc, endUtc);
                }

                return new List<PremiumRecord>();
            }
            catch (Exception ex)
            {
                Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.GetPremiumHistory({symbol}): {ex.Message}");
                return new List<PremiumRecord>();
            }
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
            if (GetPublicApiClient() is not BinancePortfolioMarginRestApiClient client)
            {
                return;
            }
            try
            {
                var spotSynced = false;
                var spot = client.GetSpotExchangeInfo();
                if (spot?.Symbols == null || spot.Symbols.Length == 0)
                {
                    Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.SyncSymbolProperties(): could not fetch spot exchangeInfo - spot trading rules were NOT synced this run.");
                }
                else
                {
                    VenueSymbolPropertiesSync.Apply($"{MarketName}/{GetType().Name}/spot", BinanceExchangeInfoParser.ParseSpot(MarketName, spot));
                    spotSynced = true;
                }

                var futuresSynced = false;
                var futures = client.GetFuturesExchangeInfo();
                if (futures?.Symbols == null || futures.Symbols.Length == 0)
                {
                    Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.SyncSymbolProperties(): could not fetch futures exchangeInfo - perpetual trading rules were NOT synced this run.");
                }
                else
                {
                    VenueSymbolPropertiesSync.Apply($"{MarketName}/{GetType().Name}/um", BinanceExchangeInfoParser.ParseFutures(MarketName, futures));
                    futuresSynced = true;
                }

                if (spotSynced && futuresSynced)
                {
                    SymbolPropertiesSynced = true;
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
            // come from the factory. Spot: combined /stream carrying trade + bookTicker + depth20@100ms
            // (3 streams/symbol, <=341 symbols/connection for Binance Spot's 1024-stream cap).
            // Futures: aggTrade + markPrice on /market/ws (2 streams/symbol, <=100) and
            // bookTicker + depth20@100ms on /public/ws (2 streams/symbol, <=100) on the UM futures WS host (200-stream cap).
            var spot = new BrokerageMultiWebSocketSubscriptionManager(
                NormalizeSpotMarketDataWsUrl(_spotWsUrl), maximumSymbolsPerConnection, maximumWebSocketConnections, symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                (ws, s) => Send(ws, s, (bs, id) => new TradeAndQuoteChannelSubscribeRequest(id, bs, TradeChannels.SpotTradeChannelName)),
                (ws, s) => Send(ws, s, (bs, id) => new TradeAndQuoteChannelUnsubscribeRequest(id, bs, TradeChannels.SpotTradeChannelName)),
                onDataMessageFor(SecurityType.Crypto), new TimeSpan(23, 45, 0));

            var futuresTrade = new BrokerageMultiWebSocketSubscriptionManager(
                NormalizeFuturesMarketDataWsUrl(_futuresWsUrl, "market"), Math.Min(maximumSymbolsPerConnection, 100), maximumWebSocketConnections, symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                (ws, s) => Send(ws, s, (bs, id) => new FuturesTradeAndMarkPriceChannelSubscribeRequest(id, bs, TradeChannels.FutureTradeChannelName)),
                (ws, s) => Send(ws, s, (bs, id) => new FuturesTradeAndMarkPriceChannelUnsubscribeRequest(id, bs, TradeChannels.FutureTradeChannelName)),
                onDataMessageFor(SecurityType.CryptoFuture), new TimeSpan(23, 45, 0));

            var futuresQuote = new BrokerageMultiWebSocketSubscriptionManager(
                NormalizeFuturesMarketDataWsUrl(_futuresWsUrl, "public"), Math.Min(maximumSymbolsPerConnection, 100), maximumWebSocketConnections, symbolWeights,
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
            // base.Connect() now syncs symbol properties before checking IsConnected, so a single
            // call here handles startup (even when ApiClient above already opened the WS) as well
            // as daily reconnects without double-fetching exchangeInfo.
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
                () => WritePortfolioMarginMargin(client.GetPortfolioMarginAccount(), balances,
                    asset => PriceInQuote(asset, "USDT", symbol => client.GetTicker(symbol, SecurityType.Crypto))));
        }

        /// <summary>
        /// Writes the account-level margin slot from <c>/papi/v1/account</c>. Equity / available / IM /
        /// MM are the venue's own USD numbers — nothing is derived. <c>MaintenanceMarginRate</c> carries
        /// <c>uniMMR</c>, a LEVEL (falls toward the liquidation line), not a percentage: the same
        /// caveat as the cross-margin write. <c>TotalLiability</c> is what the account owes —
        /// cross-margin borrow plus interest plus any UM wallet under zero, per asset — priced into
        /// USDT through <paramref name="priceInUsdt"/>. Owing a non-USDT asset is the DESIGNED state
        /// of a short spot leg (<c>AUTO_BORROW_REPAY</c> borrows the base coin), so it must not stall
        /// the write: the buying-power model reads this slot with no freshness check, and a stalled
        /// slot would size the next order off a pre-short snapshot. An owed asset that cannot be
        /// priced (helper returns 0) is left out of <c>TotalLiability</c> and named once per run at
        /// Error; the slot is still written, because the other figures do not depend on it.
        /// Nothing is written when <c>totalAvailableBalance</c> or <c>actualEquity</c> is absent:
        /// a fresh zero would silently close the venue.
        /// </summary>
        /// <param name="priceInUsdt">USDT price of an asset; 0 means "no price". Injected so the
        /// sweep can hand in the live ticker and a test can hand in numbers.</param>
        internal void WritePortfolioMarginMargin(PortfolioMarginAccount account, PortfolioMarginBalance[] balances,
            Func<string, decimal> priceInUsdt)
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
                if (string.Equals(row.Asset, "USDT", StringComparison.OrdinalIgnoreCase))
                {
                    liability += owed;
                    continue;
                }

                var price = priceInUsdt(row.Asset);
                if (price <= 0m)
                {
                    LogUnpricedLiabilityOnce(row.Asset, owed);
                    continue;
                }
                liability += owed * price;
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

        private void LogUnpricedLiabilityOnce(string asset, decimal owed)
        {
            lock (_unpricedLiabilityLock)
            {
                if (!_unpricedLiabilityLogged.Add(asset))
                {
                    return;
                }
            }

            Log.Error($"{nameof(BinancePortfolioMarginBrokerage)}.WritePortfolioMarginMargin(): {MarketName} owes {owed} {asset} " +
                      "and no USDT price could be obtained; TotalLiability is written WITHOUT this asset until it prices " +
                      "(equity / available / IM / MM are the venue's own numbers and are written as read).");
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
