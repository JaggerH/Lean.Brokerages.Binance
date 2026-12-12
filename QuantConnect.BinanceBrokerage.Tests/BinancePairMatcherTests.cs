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
using System.Linq;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Configuration;
using QuantConnect.Logging;

namespace QuantConnect.Brokerages.Binance.Tests
{
    [TestFixture]
    public class BinancePairMatcherTests
    {
        private static readonly string[] ConfigKeys =
        {
            BinancePairMatcher.SpotRestApiUrlKeyName,
            BinancePairMatcher.FuturesRestApiUrlKeyName,
            "binance-api-url",
            BinancePortfolioMarginBrokerageFactory.SpotApiUrlKey,
            BinanceFuturesBrokerageFactory.ApiUrlKeyName,
            BinancePortfolioMarginBrokerageFactory.FuturesApiUrlKey
        };

        [SetUp]
        public void SetUp()
        {
            Config.Reset();
        }

        [TearDown]
        public void TearDown()
        {
            Config.Reset();
        }

        [Test]
        public void SpotAndFuturesUrls_FollowConfiguredDemoTradingEndpoints()
        {
            ClearAllUrlKeys();
            Config.Set("binance-api-url", "https://demo-api.binance.com");
            Config.Set("binance-fapi-url", "https://testnet.binancefuture.com");

            Assert.AreEqual("https://demo-api.binance.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://testnet.binancefuture.com", BinancePairMatcher.FuturesRestApiUrl);
        }

        [Test]
        public void SpotAndFuturesUrls_FallBackToPortfolioMarginKeysThenProductionDefaults()
        {
            ClearAllUrlKeys();
            Config.Set("binance-spot-api-url", "https://spot-fallback.example.com");
            Config.Set("binance-futures-api-url", "https://futures-fallback.example.com");

            Assert.AreEqual("https://spot-fallback.example.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://futures-fallback.example.com", BinancePairMatcher.FuturesRestApiUrl);

            // binance-api-url / binance-fapi-url take priority over binance-spot-api-url / binance-futures-api-url
            Config.Set("binance-api-url", "https://demo-api.binance.com");
            Config.Set("binance-fapi-url", "https://demo-fapi.binance.com");

            Assert.AreEqual("https://demo-api.binance.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://demo-fapi.binance.com", BinancePairMatcher.FuturesRestApiUrl);

            // When all keys are blank, defaults to production
            ClearAllUrlKeys();
            Assert.AreEqual("https://api.binance.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://fapi.binance.com", BinancePairMatcher.FuturesRestApiUrl);
        }

        [Test]
        public void GetSpotFuturePairs_FiltersBySpotIntersectFuturesActiveListingAndVolume()
        {
            var candidates = new List<SymbolPair>
            {
                MakePair("BTCUSDT"),
                MakePair("ETHUSDT"),
                MakePair("SOLUSDT"),
                MakePair("币安人生USDT"), // ghost coin: in local CSV, absent on Demo
                MakePair("XVGUSDT"),      // single-sided: Spot only on Demo
                MakePair("BANKUSDT"),     // single-sided: Futures only on Demo
                MakePair("HALTUSDT"),     // BREAK status on Spot even though ticker exists
                MakePair("LOWVOLUSDT")    // active on both, but below minVolume on one leg
            };

            var spotExchangeInfo = new ExchangeInfo
            {
                Symbols = new[]
                {
                    new ExchangeInfoSymbol { Name = "BTCUSDT", Status = "TRADING" },
                    new ExchangeInfoSymbol { Name = "ETHUSDT", Status = "TRADING" },
                    new ExchangeInfoSymbol { Name = "SOLUSDT", Status = "TRADING" },
                    new ExchangeInfoSymbol { Name = "XVGUSDT", Status = "TRADING" },
                    new ExchangeInfoSymbol { Name = "HALTUSDT", Status = "BREAK" },
                    new ExchangeInfoSymbol { Name = "LOWVOLUSDT", Status = "TRADING" }
                }
            };

            var futuresExchangeInfo = new ExchangeInfo
            {
                Symbols = new[]
                {
                    new ExchangeInfoSymbol { Name = "BTCUSDT", Status = "TRADING", ContractType = "PERPETUAL" },
                    new ExchangeInfoSymbol { Name = "ETHUSDT", Status = "TRADING", ContractType = "PERPETUAL" },
                    new ExchangeInfoSymbol { Name = "SOLUSDT", Status = "TRADING", ContractType = "CURRENT_QUARTER" }, // non-perpetual must be excluded
                    new ExchangeInfoSymbol { Name = "BANKUSDT", Status = "TRADING", ContractType = "PERPETUAL" },
                    new ExchangeInfoSymbol { Name = "HALTUSDT", Status = "TRADING", ContractType = "PERPETUAL" },
                    new ExchangeInfoSymbol { Name = "LOWVOLUSDT", Status = "TRADING", ContractType = "PERPETUAL" }
                }
            };

            var spotTickers = new[]
            {
                new PriceChangeStatistics { Symbol = "BTCUSDT", QuoteVolume = "50000000" },
                new PriceChangeStatistics { Symbol = "ETHUSDT", QuoteVolume = "80000000" },
                new PriceChangeStatistics { Symbol = "SOLUSDT", QuoteVolume = "20000000" },
                new PriceChangeStatistics { Symbol = "XVGUSDT", QuoteVolume = "9000000" },
                new PriceChangeStatistics { Symbol = "HALTUSDT", QuoteVolume = "9000000" },
                new PriceChangeStatistics { Symbol = "LOWVOLUSDT", QuoteVolume = "100000" }
            };

            var futuresTickers = new[]
            {
                new PriceChangeStatistics { Symbol = "BTCUSDT", QuoteVolume = "90000000" },
                new PriceChangeStatistics { Symbol = "ETHUSDT", QuoteVolume = "40000000" },
                new PriceChangeStatistics { Symbol = "SOLUSDT", QuoteVolume = "20000000" },
                new PriceChangeStatistics { Symbol = "BANKUSDT", QuoteVolume = "9000000" },
                new PriceChangeStatistics { Symbol = "HALTUSDT", QuoteVolume = "9000000" },
                new PriceChangeStatistics { Symbol = "LOWVOLUSDT", QuoteVolume = "5000000" }
            };

            var pairs = BinancePairMatcher.GetSpotFuturePairs(
                minVolumeUsdt: 300000m,
                candidatePairsProvider: () => candidates,
                spotTickersProvider: () => spotTickers,
                futuresTickersProvider: () => futuresTickers,
                activeSpotSymbolsProvider: () => BinancePairMatcher.ParseActiveSpotSymbols(spotExchangeInfo),
                activeFuturesSymbolsProvider: () => BinancePairMatcher.ParseActiveFuturesSymbols(futuresExchangeInfo));

            var selected = pairs.Select(p => p[0].Value).ToList();
            CollectionAssert.AreEqual(new[] { "BTCUSDT", "ETHUSDT" }, selected,
                "only pairs actively TRADING on BOTH Spot and UM Perpetual Futures above minVolume may pass, sorted by volume descending");
        }

        [Test]
        public void GetSpotFuturePairs_ReturnsEmptyWhenEitherLegTickerFetchFails()
        {
            var candidates = new List<SymbolPair> { MakePair("BTCUSDT") };
            var validTickers = new[] { new PriceChangeStatistics { Symbol = "BTCUSDT", QuoteVolume = "50000000" } };

            var missingFutures = BinancePairMatcher.GetSpotFuturePairs(
                300000m, () => candidates, () => validTickers, () => null);
            var missingSpot = BinancePairMatcher.GetSpotFuturePairs(
                300000m, () => candidates, () => null, () => validTickers);

            Assert.IsEmpty(missingFutures);
            Assert.IsEmpty(missingSpot);
        }

        [Test, Explicit("network")]
        public void GetSpotFuturePairs_PrintsResults()
        {
            // Get spot-future pairs with default volume threshold
            var pairs = BinancePairMatcher.GetSpotFuturePairs();

            // 1. Print total count
            Log.Trace($"=== BinancePairMatcher.GetSpotFuturePairs Results ===");
            Log.Trace($"Total pairs found: {pairs.Count}");
            Log.Trace("");

            // 2. Print first 3 pairs
            Log.Trace("Top 3 pairs by volume:");
            foreach (var (spot, futures) in pairs.Take(3))
            {
                Log.Trace($"  Spot: {spot.Value} ({spot.SecurityType}, {spot.ID.Market})");
                Log.Trace($"  Futures: {futures.Value} ({futures.SecurityType}, {futures.ID.Market})");
                Log.Trace("");
            }

            // Assert that we got some results
            Assert.That(pairs.Count, Is.GreaterThan(0), "Should find at least one spot-future pair");
        }

        [Test, Explicit("network")]
        public void GetSpotFuturePairs_WithCustomVolume_PrintsResults()
        {
            // Test with a higher volume threshold
            var minVolume = 1000000m; // 1M USDT
            var pairs = BinancePairMatcher.GetSpotFuturePairs(minVolume);

            Log.Trace($"=== BinancePairMatcher.GetSpotFuturePairs (minVolume={minVolume:N0} USDT) ===");
            Log.Trace($"Total pairs found: {pairs.Count}");
            Log.Trace("");

            Log.Trace("Top 3 pairs by volume:");
            foreach (var (spot, futures) in pairs.Take(3))
            {
                Log.Trace($"  Spot: {spot.Value} ({spot.SecurityType}, {spot.ID.Market})");
                Log.Trace($"  Futures: {futures.Value} ({futures.SecurityType}, {futures.ID.Market})");
                Log.Trace("");
            }
        }

        private static SymbolPair MakePair(string symbol) => new(
            Symbol.Create(symbol, SecurityType.Crypto, Market.Binance),
            Symbol.Create(symbol, SecurityType.CryptoFuture, Market.Binance));

        private static void ClearAllUrlKeys()
        {
            foreach (var key in ConfigKeys)
            {
                Config.Set(key, string.Empty);
            }
        }
    }
}
