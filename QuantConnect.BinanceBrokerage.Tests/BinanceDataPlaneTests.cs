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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using Moq;
using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Enums;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Binance writes into the process-level data plane the Python adjudicator reads. Without these
    /// stamps the adjudicator cannot tell a live Binance feed from a dead one, and — worse — cannot
    /// read "this contract is absent from the holdings list" as "flat" rather than as "nobody ever
    /// told me about it". Channels: <c>positions-snapshot</c> (one-shot proof the holdings sweep
    /// completed), <c>listen-key</c> (the only periodic liveness probe this venue has), and
    /// <c>user-data</c> (informational, every user-stream message). Venue is always
    /// <see cref="Market.Binance"/> — spot, cross-margin and USDT futures all share it.
    /// Spec: Lean docs/superpowers/specs/2026-08-28-venue-liveness-heartbeats-design.md.
    /// </summary>
    [TestFixture]
    public class BinanceDataPlaneTests
    {
        [SetUp]
        public void Reset() => BrokerageDataService.Reset();

        [TearDown]
        public void Cleanup() => BrokerageDataService.Reset();

        /// <summary>
        /// A REST client that never leaves the process: the two holdings tests only care whether the
        /// sweep returned or threw.
        /// </summary>
        private class StubApiClient : BinanceBaseRestApiClient
        {
            private readonly Func<List<Holding>> _holdings;

            public StubApiClient(Func<List<Holding>> holdings)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret",
                    "https://localhost", null)
            {
                _holdings = holdings;
            }

            public override List<Holding> GetAccountHoldings() => _holdings();

            // Never reached: nothing in these tests deserializes an account payload.
            protected override JsonConverter CreateAccountConverter() =>
                throw new NotSupportedException();
        }

        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

        /// <summary>
        /// <c>ApiClient</c> is a read-only projection of the private lazy that <c>Initialize</c>
        /// builds; setting the lazy directly is what keeps the harness offline.
        /// </summary>
        private static void SetApiClient(BinanceBrokerage brokerage, BinanceBaseRestApiClient client) =>
            typeof(BinanceBrokerage)
                .GetField("_apiClientLazy", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, new Lazy<BinanceBaseRestApiClient>(() => client));

        /// <summary>
        /// A trading-shaped instance: an algorithm was injected, as in the silence tests. Takes the
        /// instance rather than building one so the same shape can be given to a subclass
        /// (<see cref="BinanceUSBrokerage"/>), whose only difference here is its <c>MarketName</c>.
        /// </summary>
        private static BinanceBrokerage TradingInstance(BinanceBrokerage instance = null)
        {
            var brokerage = instance ?? new BinanceBrokerage();
            brokerage.CachedOrderIDs = new ConcurrentDictionary<int, Order>();

            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.NewYork));
            var transactions = new SecurityTransactionManager(null, securities);
            transactions.SetOrderProcessor(new Mock<IOrderProcessor>().Object);

            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.Securities).Returns(securities);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            return brokerage;
        }

        /// <summary>An account-position update: well formed, carries no execution, touches no order state.</summary>
        private static WebSocketMessage AccountPositionMessage() => new WebSocketMessage(null,
            new WebSocketClientWrapper.TextMessage
            {
                Message = "{\"e\":\"outboundAccountPosition\",\"E\":1564034571105,\"u\":1564034571073,\"B\":[]}"
            });

        [Test]
        public void CompletedHoldingsSweepStampsPositionsSnapshot()
        {
            // 裁决器要的证明："扫过了、列表里没有的就是平的"。REST 正常返回（哪怕空列表）才算扫过。
            var brokerage = TradingInstance();
            SetApiClient(brokerage, new StubApiClient(() => new List<Holding>()));

            brokerage.GetAccountHoldings();

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var at));
            Assert.Less((DateTime.UtcNow - at).TotalSeconds, 5);
        }

        [Test]
        public void FailedHoldingsSweepDoesNotStamp()
        {
            var brokerage = TradingInstance();
            SetApiClient(brokerage, new StubApiClient(() => throw new Exception("REST refused")));

            Assert.Throws<Exception>(() => brokerage.GetAccountHoldings());

            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _),
                "扫描失败不许盖戳——否则「没有」会被当成「平的」");
        }

        /// <summary>
        /// The venue key is the instance's own <c>MarketName</c>, not a Binance literal.
        /// <see cref="BinanceUSBrokerage"/> is a subclass of the class under test, so a literal
        /// would have it stamping the <c>binance</c> venue: the adjudicator would then read a
        /// contract missing from Binance's holdings as flat, on the strength of a sweep that only
        /// ever asked Binance.US. A wrong stamp is worse than no stamp — no stamp fails loud.
        /// </summary>
        [Test]
        public void BinanceUSHoldingsSweepStampsItsOwnVenueAndNotBinance()
        {
            var brokerage = TradingInstance(new BinanceUSBrokerage());
            SetApiClient(brokerage, new StubApiClient(() => new List<Holding>()));

            brokerage.GetAccountHoldings();

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.BinanceUS, "positions-snapshot", out _),
                "BinanceUS 扫过了，戳就该盖在 binanceus 上");
            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _),
                "BinanceUS 的扫描不许给 binance 盖戳——那会让裁决器凭一次没碰过 Binance 的扫描把合约判成平的");
        }

        /// <summary>
        /// The listen-key channel name has to follow the connection mode, because the name carries
        /// an implied staleness threshold (2x the probe interval) and the modes' intervals differ by
        /// 47x. What this pins is the mapping only — the two call sites that consume it live inside
        /// lambdas registered by <c>SetJobInit</c>, which needs credentials and a live websocket, so
        /// no offline construction in this project can reach them. Those stay review-verified.
        /// </summary>
        [TestCase(BinanceConnectionMode.StandardListenKey, "listen-key")]
        [TestCase(BinanceConnectionMode.CrossMarginToken, "listen-key-daily")]
        [TestCase(BinanceConnectionMode.WsApiSignature, null)]
        public void ListenKeyChannelFollowsConnectionMode(BinanceConnectionMode mode, string expected)
        {
            var brokerage = new BinanceBrokerage();
            typeof(BinanceBrokerage)
                .GetField("_connectionMode", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, mode);

            var channel = typeof(BinanceBrokerage)
                .GetProperty("ListenKeyChannel", BindingFlags.Instance | BindingFlags.NonPublic)
                .GetValue(brokerage);

            Assert.AreEqual(expected, channel,
                "CrossMargin 每 23.5 小时才续一次，报成 30 分钟的 listen-key 一小时内就会超阈值狂报警；" +
                "WsApiSignature 根本没有 listenKey 探针，盖一次戳就是一个永远不再更新的假活信号——" +
                "不盖戳让裁决器如实说「没验到」");
        }

        [Test]
        public void UserStreamMessageStampsUserData()
        {
            var brokerage = TradingInstance();

            brokerage.OnUserMessage(AccountPositionMessage());

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "user-data", out _));
        }

        [Test]
        public void DataQueueHandlerOnlyInstanceDoesNotStampUserData()
        {
            // No algorithm — the market-data-only shape from BinanceDataQueueHandlerOnlySilenceTests.
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };

            brokerage.OnUserMessage(AccountPositionMessage());

            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "user-data", out _),
                "行情专用实例不消费用户数据流，它盖的戳只会让裁决器以为私有流还活着");
        }
    }
}
