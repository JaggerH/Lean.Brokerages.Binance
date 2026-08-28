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
    /// Binance writes into the process-level data plane the Python adjudicator reads. What it writes
    /// is liveness only — it never reports a position or a balance there, so it must never claim the
    /// holdings list is complete either; leg reconciliation for a Binance leg stays "没验到" by design.
    /// Covered here:
    /// <list type="bullet">
    ///   <item><c>user-data</c> — stamped on every user-stream message, and only by an instance that
    ///   actually consumes that stream (a data-queue-handler-only instance must stay silent).</item>
    ///   <item>the venue key is the instance's own <c>MarketName</c>, never a Binance literal, so a
    ///   <see cref="BinanceUSBrokerage"/> cannot vouch for the <c>binance</c> venue.</item>
    ///   <item>the listen-key channel name follows the connection mode, because the name carries an
    ///   implied staleness threshold and the modes' probe intervals differ by 47x.</item>
    /// </list>
    /// Spec: Lean docs/superpowers/specs/2026-08-28-venue-liveness-heartbeats-design.md.
    /// </summary>
    [TestFixture]
    public class BinanceDataPlaneTests
    {
        [SetUp]
        public void Reset() => BrokerageDataService.Reset();

        [TearDown]
        public void Cleanup() => BrokerageDataService.Reset();

        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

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

        /// <summary>
        /// The venue key is the instance's own <c>MarketName</c>, not a Binance literal.
        /// <see cref="BinanceUSBrokerage"/> is a subclass of the class under test, so a literal
        /// would have a Binance.US user stream vouching for the <c>binance</c> venue: the
        /// adjudicator would then call the Binance leg live on the strength of a feed that only ever
        /// carried Binance.US. A wrong stamp is worse than no stamp — no stamp fails loud.
        /// </summary>
        [Test]
        public void BinanceUSUserStreamStampsItsOwnVenueAndNotBinance()
        {
            var brokerage = TradingInstance(new BinanceUSBrokerage());

            brokerage.OnUserMessage(AccountPositionMessage());

            // MarketName is protected, so the venue is asserted through the stamp it produced:
            // the key landing on binanceus IS the proof the instance used its own MarketName.
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.BinanceUS, "user-data", out _),
                "BinanceUS 的用户流，戳就该盖在 binanceus 上");
            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "user-data", out _),
                "BinanceUS 的用户流不许给 binance 盖戳——那会让裁决器凭另一个场所的流把 binance 判成活的");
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

        [Test]
        public void AccountProbeStampsOnlyWhenTheVenueAnswered()
        {
            // 60s 一次的账户探针是这个场所唯一的短周期活性证据：用户流有事才推，listenKey 续期
            // 半小时到一天一次。回包了才盖；抛错或空回包都不盖——不盖才会被裁决器判"没验到"。
            var brokerage = TradingInstance();

            brokerage.ProbeAccount(() => throw new Exception("REST down"));
            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));

            brokerage.ProbeAccount(() => null);
            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));

            brokerage.ProbeAccount(() => Array.Empty<Brokerages.Binance.Messages.BalanceEntry>());
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out var at));
            Assert.Less((DateTime.UtcNow - at).TotalSeconds, 5);
        }

        [Test]
        public void AccountProbeUsesTheInstanceMarketName()
        {
            var brokerage = TradingInstance(new BinanceUSBrokerage());
            brokerage.ProbeAccount(() => Array.Empty<Brokerages.Binance.Messages.BalanceEntry>());
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.BinanceUS, "account-poll", out _));
            Assert.IsFalse(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));
        }
    }
}
