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
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Interfaces;
using QuantConnect.Orders;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies PostOnly order body generation across Spot, Cross Margin, UM Futures, Coin-M Futures,
    /// and Portfolio Margin for both <see cref="BinanceOrderProperties"/> and
    /// <see cref="ArbitrageOrderProperties"/>.
    /// </summary>
    [TestFixture]
    public class BinancePostOnlyOrderBodyTests
    {
        private static readonly Symbol SpotSymbol = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
        private static readonly Symbol UmFutureSymbol = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
        private static readonly Symbol CoinFutureSymbol = Symbol.Create("BTCUSD", SecurityType.CryptoFuture, Market.Binance);

        private static IEnumerable<TestCaseData> PostOnlyPropertiesCases()
        {
            yield return new TestCaseData(new BinanceOrderProperties { PostOnly = true }).SetName("BinanceOrderProperties");
            yield return new TestCaseData(new ArbitrageOrderProperties { PostOnly = true }).SetName("ArbitrageOrderProperties");
        }

        private static IEnumerable<TestCaseData> NonPostOnlyPropertiesCases()
        {
            yield return new TestCaseData(null).SetName("NullProperties");
            yield return new TestCaseData(new BinanceOrderProperties { PostOnly = false }).SetName("BinancePostOnlyFalse");
            yield return new TestCaseData(new ArbitrageOrderProperties { PostOnly = false }).SetName("ArbitragePostOnlyFalse");
            yield return new TestCaseData(new ArbitrageOrderProperties { MarketableLimit = true }).SetName("ArbitrageMarketableLimit");
        }

        [TestCaseSource(nameof(PostOnlyPropertiesCases))]
        public void Spot_PostOnly_ProducesLimitMakerWithoutTimeInForce(IOrderProperties properties)
        {
            var probe = new SpotProbe();
            var body = probe.BodyFor(new LimitOrder(SpotSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT_MAKER", body["type"]);
            Assert.IsFalse(body.ContainsKey("timeInForce"), "Spot LIMIT_MAKER must not send timeInForce");
        }

        [TestCaseSource(nameof(NonPostOnlyPropertiesCases))]
        public void Spot_NonPostOnly_ProducesLimitGtc(IOrderProperties properties)
        {
            var probe = new SpotProbe();
            var body = probe.BodyFor(new LimitOrder(SpotSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT", body["type"]);
            Assert.AreEqual("GTC", body["timeInForce"]);
        }

        [TestCaseSource(nameof(PostOnlyPropertiesCases))]
        public void CrossMargin_PostOnly_ProducesLimitMakerWithoutTimeInForce(IOrderProperties properties)
        {
            var probe = new CrossMarginProbe();
            var body = probe.BodyFor(new LimitOrder(SpotSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT_MAKER", body["type"]);
            Assert.IsFalse(body.ContainsKey("timeInForce"));
            Assert.AreEqual("FALSE", body["isisolated"]);
            Assert.AreEqual("MARGIN_BUY", body["sideEffectType"]);
        }

        [TestCaseSource(nameof(PostOnlyPropertiesCases))]
        public void UmFutures_PostOnly_ProducesLimitWithGtx(IOrderProperties properties)
        {
            var probe = new UmFuturesProbe();
            var body = probe.BodyFor(new LimitOrder(UmFutureSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT", body["type"]);
            Assert.AreEqual("GTX", body["timeInForce"]);
        }

        [TestCaseSource(nameof(NonPostOnlyPropertiesCases))]
        public void UmFutures_NonPostOnly_ProducesLimitGtc(IOrderProperties properties)
        {
            var probe = new UmFuturesProbe();
            var body = probe.BodyFor(new LimitOrder(UmFutureSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT", body["type"]);
            Assert.AreEqual("GTC", body["timeInForce"]);
        }

        [TestCaseSource(nameof(PostOnlyPropertiesCases))]
        public void CoinFutures_PostOnly_ProducesLimitWithGtx(IOrderProperties properties)
        {
            var probe = new CoinFuturesProbe();
            var body = probe.BodyFor(new LimitOrder(CoinFutureSymbol, 1m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT", body["type"]);
            Assert.AreEqual("GTX", body["timeInForce"]);
        }

        [TestCaseSource(nameof(NonPostOnlyPropertiesCases))]
        public void CoinFutures_NonPostOnly_ProducesLimitGtc(IOrderProperties properties)
        {
            var probe = new CoinFuturesProbe();
            var body = probe.BodyFor(new LimitOrder(CoinFutureSymbol, 1m, 60000m, DateTime.UtcNow, properties: properties));

            Assert.AreEqual("LIMIT", body["type"]);
            Assert.AreEqual("GTC", body["timeInForce"]);
        }

        [TestCaseSource(nameof(PostOnlyPropertiesCases))]
        public void PortfolioMargin_PostOnly_ProducesGtxOnUmAndLimitMakerOnSpot(IOrderProperties properties)
        {
            var probe = new PortfolioMarginProbe();

            var um = probe.BodyFor(new LimitOrder(UmFutureSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));
            Assert.AreEqual("LIMIT", um["type"]);
            Assert.AreEqual("GTX", um["timeInForce"]);
            Assert.AreEqual("BOTH", um["positionSide"]);

            var spot = probe.BodyFor(new LimitOrder(SpotSymbol, 0.01m, 60000m, DateTime.UtcNow, properties: properties));
            Assert.AreEqual("LIMIT_MAKER", spot["type"]);
            Assert.IsFalse(spot.ContainsKey("timeInForce"));
            Assert.AreEqual("AUTO_BORROW_REPAY", spot["sideEffectType"]);
        }

        private sealed class SpotProbe : BinanceSpotRestApiClient
        {
            public SpotProbe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", "https://api.binance.com", null) { }
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }

        private sealed class CrossMarginProbe : BinanceCrossMarginRestApiClient
        {
            public CrossMarginProbe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", "https://api.binance.com", null) { }
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }

        private sealed class UmFuturesProbe : BinanceFuturesRestApiClient
        {
            public UmFuturesProbe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", "https://fapi.binance.com", null) { }
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }

        private sealed class CoinFuturesProbe : BinanceCoinFuturesRestApiClient
        {
            public CoinFuturesProbe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", "https://dapi.binance.com", null) { }
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }

        private sealed class PortfolioMarginProbe : BinancePortfolioMarginRestApiClient
        {
            public PortfolioMarginProbe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret",
                "https://papi.binance.com", "https://api.binance.com", "https://fapi.binance.com", null) { }
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }
    }
}
