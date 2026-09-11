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
using NUnit.Framework;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Constants;
using QuantConnect.Orders;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// The account-trades endpoint does NOT have one shape across the Binance family, and treating
    /// it as if it did costs accuracy in both directions.
    /// </summary>
    /// <remarks>
    /// Measured against demo with real credentials:
    /// spot <c>/api/v3/myTrades</c> without a symbol → <c>-1102 Mandatory parameter 'symbol' was not
    /// sent</c>; futures <c>/fapi/v1/userTrades</c> and <c>/dapi/v1/userTrades</c> without a symbol →
    /// the whole account. Two controls rule out "the parameter was silently ignored": an invalid
    /// symbol is rejected (<c>-1121</c>), and a symbol-less 30-day request is rejected for the
    /// WINDOW (<c>-4165 Maximum time interval is 7 days</c>), which only a parsed and executed query
    /// could produce.
    ///
    /// These are offline: they assert the shape this code asks for, never the exchange's answer.
    /// </remarks>
    [TestFixture]
    public class BinanceAccountTradesEndpointShapeTests
    {
        private const string SpotUrl = "https://api.binance.com";
        private const string FuturesUrl = "https://fapi.binance.com";
        private const string CoinFuturesUrl = "https://dapi.binance.com";

        [Test]
        public void SpotRequiresASymbol()
        {
            Assert.IsTrue(new SpotProbe().RequiresSymbol,
                "spot myTrades answers a symbol-less request with -1102, so the code must not ask that way");
        }

        [Test]
        public void CrossMarginRequiresASymbol()
        {
            Assert.IsTrue(new CrossMarginProbe().RequiresSymbol);
        }

        [Test]
        public void UsdMFuturesDoesNotRequireASymbol()
        {
            Assert.IsFalse(new FuturesProbe().RequiresSymbol,
                "fapi userTrades covers the whole account in one call - the per-symbol iteration is spot's " +
                "constraint and must not be imposed here");
        }

        [Test]
        public void CoinMFuturesDoesNotRequireASymbol()
        {
            Assert.IsFalse(new CoinFuturesProbe().RequiresSymbol,
                "dapi behaves as fapi does; it inherits the override rather than re-deciding");
        }

        [Test]
        public void SpotWindowIsCappedAt24Hours()
        {
            Assert.AreEqual(TimeSpan.FromHours(24), new SpotProbe().MaxWindow);
        }

        [Test]
        public void FuturesWindowIsCappedAt7Days()
        {
            Assert.AreEqual(TimeSpan.FromDays(7), new FuturesProbe().MaxWindow);
            Assert.AreEqual(TimeSpan.FromDays(7), new CoinFuturesProbe().MaxWindow);
        }

        [Test]
        public void NoWindowExceedsItsEndpointsCap()
        {
            // Asking for LESS than allowed is always legal; asking for more is -4165. So the only
            // direction that can be wrong is too large, and cross margin sitting on the tighter
            // spot default is deliberate rather than an oversight.
            Assert.LessOrEqual(new SpotProbe().MaxWindow, TimeSpan.FromHours(24));
            Assert.LessOrEqual(new CrossMarginProbe().MaxWindow, TimeSpan.FromHours(24));
            Assert.LessOrEqual(new FuturesProbe().MaxWindow, TimeSpan.FromDays(7));
            Assert.LessOrEqual(new CoinFuturesProbe().MaxWindow, TimeSpan.FromDays(7));
        }

        [Test]
        public void SpotRefusesASymbolLessRequestLocally_WithoutCallingTheExchange()
        {
            // Refused here rather than sent and rejected remotely: a -1102 round trip costs weight
            // and tells the caller nothing this code did not already know.
            var exception = Assert.Throws<ArgumentException>(
                () => new SpotProbe().GetAccountTrades(null, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow));
            Assert.That(exception.Message, Does.Contain("-1102"));
        }

        [Test]
        public void FuturesResolvesAlgoEndpointFromTheOrderNotJustItsType()
        {
            var probe = new FuturesProbe();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
            Assert.AreEqual("order", probe.EndpointFor(new LimitOrder(symbol, 1m, 100m, DateTime.UtcNow)));
            Assert.AreEqual(AlgoOrderEndpoints.Trade, probe.EndpointFor(new StopMarketOrder(symbol, 1m, 90m, DateTime.UtcNow)));
        }

        [Test]
        public void TypedHooksFallBackToTheUntypedShape()
        {
            var probe = new FuturesProbe();
            Assert.AreEqual(probe.TradesEndpointFor(null), probe.TradesEndpointFor(SecurityType.CryptoFuture));
            Assert.AreEqual(probe.MaxWindow, probe.WindowFor(SecurityType.CryptoFuture));
            Assert.AreEqual("order", probe.QueryEndpointFor(SecurityType.CryptoFuture));
            Assert.AreEqual(probe.DataEndpointFor(null), probe.DataEndpointFor(SecurityType.CryptoFuture));
        }

        #region Probes - expose the protected shape members without reaching the network

        private class SpotProbe : BinanceSpotRestApiClient
        {
            public SpotProbe() : base(null, null, "key", "secret", SpotUrl, null) { }
            public bool RequiresSymbol => AccountTradesRequireSymbol;
            public TimeSpan MaxWindow => MaxAccountTradesWindow;
        }

        private class CrossMarginProbe : BinanceCrossMarginRestApiClient
        {
            public CrossMarginProbe() : base(null, null, "key", "secret", SpotUrl, null) { }
            public bool RequiresSymbol => AccountTradesRequireSymbol;
            public TimeSpan MaxWindow => MaxAccountTradesWindow;
        }

        private class FuturesProbe : BinanceFuturesRestApiClient
        {
            public FuturesProbe() : base(null, null, "key", "secret", FuturesUrl, null) { }
            public bool RequiresSymbol => AccountTradesRequireSymbol;
            public TimeSpan MaxWindow => MaxAccountTradesWindow;
            public string EndpointFor(Order order) => ResolveOrderEndpoint(order);
            public string TradesEndpointFor(SecurityType? t) => AccountTradesEndpointFor(t);
            public TimeSpan WindowFor(SecurityType? t) => MaxAccountTradesWindowFor(t);
            public string QueryEndpointFor(SecurityType? t) => OrderQueryEndpointFor(t);
            public string DataEndpointFor(SecurityType? t) => GetBaseDataEndpoint(t);
        }

        private class CoinFuturesProbe : BinanceCoinFuturesRestApiClient
        {
            public CoinFuturesProbe() : base(null, null, "key", "secret", CoinFuturesUrl, null) { }
            public bool RequiresSymbol => AccountTradesRequireSymbol;
            public TimeSpan MaxWindow => MaxAccountTradesWindow;
        }

        #endregion
    }
}
