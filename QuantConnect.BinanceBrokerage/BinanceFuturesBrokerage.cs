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

using System.Collections.Generic;
using QuantConnect.Data;
using QuantConnect.Util;
using QuantConnect.Packets;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Configuration;
using QuantConnect.Brokerages.Binance.Constants;
using System;
using QuantConnect.Brokerages.Binance.Messages;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance USDT Futures brokerage implementation
    /// </summary>
    [BrokerageFactory(typeof(BinanceFuturesBrokerageFactory))]
    public class BinanceFuturesBrokerage : BinanceBrokerage, IFundingRateHistoryProvider
    {
        /// <summary>
        /// Gets the trade channel name used for streaming trade information in the overridden context.
        /// </summary>
        /// <remarks>
        /// The <see cref="TradeChannelName"/> property represents the specific trade channel name utilized for streaming
        /// trade data in the overridden context. In this specific implementation, it returns the constant value
        /// <see cref="TradeChannels.FutureTradeChannelName"/>, indicating the use of Future Trade Streams.
        /// </remarks>
        /// <value>
        /// The value is the channel name for Future Trade Streams: <c>aggTrade</c>.
        /// </value>
        protected override string TradeChannelName => TradeChannels.FutureTradeChannelName;

        public BinanceFuturesBrokerage() : base(Market.Binance)
        {
        }

        /// <summary>
        /// Constructor for brokerage
        /// </summary>
        /// <param name="apiKey">api key</param>
        /// <param name="apiSecret">api secret</param>
        /// <param name="restApiUrl">The rest api url</param>
        /// <param name="webSocketBaseUrl">The web socket base url</param>
        /// <param name="algorithm">the algorithm instance is required to retrieve account type</param>
        /// <param name="aggregator">the aggregator for consolidating ticks</param>
        /// <param name="job">The live job packet</param>
        public BinanceFuturesBrokerage(string apiKey, string apiSecret, string restApiUrl, string webSocketBaseUrl, IAlgorithm algorithm, IDataAggregator aggregator, LiveNodePacket job)
            : base(apiKey, apiSecret, restApiUrl, webSocketBaseUrl, webSocketBaseUrl, algorithm, aggregator, job, Market.Binance)
        {
        }

        protected override void SetJobInit(LiveNodePacket job, IDataAggregator aggregator)
        {
            Initialize(
                BinanceFuturesBrokerageFactory.GetPrivateWsUrl(job.BrokerageData[BinanceFuturesBrokerageFactory.WebSocketUrlKeyName]),
                orderWsUrl: null,
                job.BrokerageData[BinanceFuturesBrokerageFactory.ApiUrlKeyName],
                job.BrokerageData["binance-api-key"],
                job.BrokerageData["binance-api-secret"],
                null,
                aggregator,
                job,
                Market.Binance
            );
        }

        /// <summary>
        /// Checks if this brokerage supports the specified symbol
        /// </summary>
        /// <param name="symbol">The symbol</param>
        /// <returns>returns true if brokerage supports the specified symbol; otherwise false</returns>
        protected override bool CanSubscribe(Symbol symbol)
        {
            if (!base.CanSubscribe(symbol))
            {
                return false;
            }
            CurrencyPairUtil.DecomposeCurrencyPair(symbol, out var _, out var quoteCurrency);

            return quoteCurrency.Equals("USDT", StringComparison.InvariantCultureIgnoreCase)
                || quoteCurrency.Equals("BUSD", StringComparison.InvariantCultureIgnoreCase)
                || quoteCurrency.Equals("USDC", StringComparison.InvariantCultureIgnoreCase);
        }

        /// <summary>
        /// Returns a rate limiter configured based on the deployment target.
        /// </summary>
        /// <param name="deploymentTarget">The deployment target.</param>
        /// <returns>A RateGate instance with the appropriate limits.</returns>
        protected override RateGate GetRateLimiter(DeploymentTarget deploymentTarget)
        {
            // Lower limits for CloudPlatform since all deployments share one IP
            var maxRequests = deploymentTarget == DeploymentTarget.CloudPlatform ? 100 : 300;
            return new RateGate(maxRequests, TimeSpan.FromSeconds(10));
        }

        /// <summary>
        /// Get's the appropiate API client to use
        /// </summary>
        protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
            string restApiUrl, string apiKey, string apiSecret, RateGate rateGate)
        {
            if (string.IsNullOrWhiteSpace(restApiUrl))
            {
                restApiUrl = Config.Get(BinanceFuturesBrokerageFactory.ApiUrlKeyName, "https://fapi.binance.com");
            }
            return new BinanceFuturesRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, rateGate);
        }

        /// <summary>
        /// <see cref="IFundingRateHistoryProvider"/> implementation: fetches settled funding rate history
        /// (newest first) for Binance USD-M perpetual contracts. Non-perpetual symbols return an empty list.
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
                if (GetPublicApiClient() is BinanceFuturesRestApiClient futuresClient)
                {
                    return futuresClient.GetFundingRateHistory(brokerageSymbol, limit);
                }

                return new List<FundingRateRecord>();
            }
            catch (Exception ex)
            {
                Log.Error($"{nameof(BinanceFuturesBrokerage)}.GetFundingRateHistory({symbol}): {ex.Message}");
                return new List<FundingRateRecord>();
            }
        }

        /// <summary>
        /// <see cref="IFundingRateHistoryProvider"/> implementation: fetches minute-level premium index
        /// history in <c>(startUtc, endUtc]</c> (oldest first) for Binance USD-M perpetual contracts.
        /// Non-perpetual symbols return an empty list.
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
                if (GetPublicApiClient() is BinanceFuturesRestApiClient futuresClient)
                {
                    return futuresClient.GetPremiumHistory(brokerageSymbol, startUtc, endUtc);
                }

                return new List<PremiumRecord>();
            }
            catch (Exception ex)
            {
                Log.Error($"{nameof(BinanceFuturesBrokerage)}.GetPremiumHistory({symbol}): {ex.Message}");
                return new List<PremiumRecord>();
            }
        }

        /// <summary>
        /// Get's the supported security type by the brokerage
        /// </summary>
        protected override SecurityType GetSupportedSecurityType()
        {
            return SecurityType.CryptoFuture;
        }

        /// <summary>
        /// One sweep off <c>/fapi/v2/account</c>: reads the full USD-M Futures account snapshot ONCE
        /// and derives balances, positions, and the live account-level margin slot from that same
        /// reply (no duplicate HTTP call and no cross-snapshot skew).
        /// Coin-M (<see cref="BinanceCoinFuturesRestApiClient"/>) is intentionally excluded because
        /// its balances and margin are coin-denominated rather than USD/USDT-denominated.
        /// </summary>
        protected override List<Holding> SweepAccountWithMargin(BinanceBaseRestApiClient apiClient)
        {
            if (apiClient is not BinanceFuturesRestApiClient futuresClient || apiClient is BinanceCoinFuturesRestApiClient)
            {
                return base.SweepAccountWithMargin(apiClient);
            }

            FuturesAccountInformation account = null;
            return SweepAccount(
                () =>
                {
                    account = futuresClient.GetFuturesAccountInformation();
                    return account == null ? null : BinanceFuturesRestApiClient.ToCashBalances(account);
                },
                () => futuresClient.ToHoldings(account),
                () => WriteFuturesMargin(account));
        }

        /// <summary>
        /// Publishes the USD-M Futures account-level margin slot from <c>GET /fapi/v2/account</c>
        /// into <see cref="BrokerageDataService"/> under <see cref="BinanceBrokerage.MarketName"/>.
        /// </summary>
        /// <remarks>
        /// Guard: writes nothing when <c>totalMarginBalance</c>, <c>availableBalance</c>, or
        /// <c>totalMaintMargin</c> is absent from the payload so partial/legacy/Coin-M fixtures
        /// never poison the margin slot with a fresh <c>0</c>.
        /// <para>
        /// Rate convention matches <c>BrokerageMarginRatioSource</c> (1 = liquidation line, higher
        /// is safer, 0 when flat so <c>IsFreshFlat</c> reports infinite headroom):
        /// <c>MaintenanceMarginRate = totalMaintMargin &gt; 0 ? totalMarginBalance / totalMaintMargin : 0</c>,
        /// <c>InitialMarginRate = totalInitialMargin &gt; 0 ? totalMarginBalance / totalInitialMargin : 0</c>.
        /// </para>
        /// </remarks>
        internal void WriteFuturesMargin(FuturesAccountInformation account)
        {
            if (account?.TotalMarginBalance == null
                || account.AvailableBalance == null
                || account.TotalMaintMargin == null)
            {
                Log.Error($"{nameof(BinanceFuturesBrokerage)}.WriteFuturesMargin(): {MarketName} /fapi/v2/account " +
                          "reply lacks totalMarginBalance, availableBalance, or totalMaintMargin; margin slot left as it was.");
                return;
            }

            var marginBalance = account.TotalMarginBalance.Value;
            var availableMargin = account.AvailableBalance.Value;
            var initialMarginUsed = account.TotalInitialMargin ?? 0m;
            var maintMarginUsed = account.TotalMaintMargin.Value;
            var initialMarginRate = initialMarginUsed > 0m ? marginBalance / initialMarginUsed : 0m;
            var maintenanceMarginRate = maintMarginUsed > 0m ? marginBalance / maintMarginUsed : 0m;
            var venueTimeUtc = account.UpdateTime > 0
                ? Time.UnixMillisecondTimeStampToDateTime(account.UpdateTime)
                : default;

            BrokerageDataService.Instance.UpdateMargin(MarketName, new BrokerageDataService.AccountMarginData
            {
                TotalEquity = marginBalance,
                AvailableMargin = availableMargin,
                MarginBalance = marginBalance,
                InitialMarginUsed = initialMarginUsed,
                MaintenanceMarginUsed = maintMarginUsed,
                InitialMarginRate = initialMarginRate,
                MaintenanceMarginRate = maintenanceMarginRate,
                TotalLiability = 0m,
                VenueTimeUtc = venueTimeUtc
            });
        }

        private protected override Dictionary<TickType, DataQueueHandlerSubscriptionManager> CreateSubscriptionManager(
            string dataWsUrl,
            int maximumWebSocketConnections,
            Dictionary<Symbol, int> symbolWeights,
            int maximumSymbolsPerConnection,
            Func<SecurityType, Action<WebSocketMessage>> onDataMessageFor)
        {
            // dataWsUrl is the private user-data stream; derive sibling
            // market (aggTrade + markPrice) and public (bookTicker + depth20@100ms) stream URLs.
            // Binance USD-M Futures allows up to 200 streams per connection:
            // tradeManager subscribes 2 streams/symbol (<=100), quoteManager subscribes 2 streams/symbol (<=100).
            var tradeUrl = NormalizeFuturesMarketDataWsUrl(dataWsUrl, "market");
            var quoteUrl = NormalizeFuturesMarketDataWsUrl(dataWsUrl, "public");
            var onDataMessage = onDataMessageFor(SecurityType.CryptoFuture);

            var tradeManager = new BrokerageMultiWebSocketSubscriptionManager(
                tradeUrl,
                Math.Min(maximumSymbolsPerConnection, 100),
                maximumWebSocketConnections,
                symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                SubscribeTrade,
                UnsubscribeTrade,
                onDataMessage,
                new TimeSpan(23, 45, 0));

            var quoteManager = new BrokerageMultiWebSocketSubscriptionManager(
                quoteUrl,
                Math.Min(maximumSymbolsPerConnection, 100),
                maximumWebSocketConnections,
                symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                SubscribeQuote,
                UnsubscribeQuote,
                onDataMessage,
                new TimeSpan(23, 45, 0));

            return new()
            {
                [TickType.Trade] = tradeManager,
                [TickType.Quote] = quoteManager
            };
        }

        private bool SubscribeTrade(IWebSocket ws, Symbol symbol)
        {
            return Send(ws, symbol, (bs, requestId) => new FuturesTradeAndMarkPriceChannelSubscribeRequest(requestId, bs, TradeChannelName));
        }

        private bool UnsubscribeTrade(IWebSocket ws, Symbol symbol)
        {
            return Send(ws, symbol, (bs, requestId) => new FuturesTradeAndMarkPriceChannelUnsubscribeRequest(requestId, bs, TradeChannelName));
        }

        private bool SubscribeQuote(IWebSocket ws, Symbol symbol)
        {
            return Send(ws, symbol, (bs, requestId) => new QuoteChannelSubscribeRequest(requestId, bs));
        }

        private bool UnsubscribeQuote(IWebSocket ws, Symbol symbol)
        {
            return Send(ws, symbol, (bs, requestId) => new QuoteChannelUnsubscribeRequest(requestId, bs));
        }
    }
}
