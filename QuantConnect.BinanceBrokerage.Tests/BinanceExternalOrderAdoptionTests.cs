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
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Orders.Ledger;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Tests.Common.Securities;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Binance adopts venue-initiated orders on their NEW event
    /// (<c>OnNewBrokerageOrder</c>), and that covers the ordinary liquidation. It does NOT cover a
    /// TRADE whose NEW never reached us — an ADL, or a reconnect in the middle of a liquidation.
    /// Those fills used to be dropped with a Trace line, so the engine account silently fell behind
    /// the venue. Spec: Lean docs/superpowers/specs/2026-08-26-unowned-fill-handling.md.
    /// </summary>
    [TestFixture]
    public class BinanceExternalOrderAdoptionTests
    {
        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

        /// <summary>
        /// <c>Initialize</c> is the only place that builds the symbol mapper, and it needs
        /// credentials and a websocket. Setting the field directly keeps the harness offline.
        /// </summary>
        private static void SetSymbolMapper(BinanceBrokerage brokerage) =>
            typeof(BinanceBrokerage)
                .GetField("_symbolMapper", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, new SymbolPropertiesDatabaseSymbolMapper(Market.Binance));

        /// <summary>
        /// A liquidation TRADE arriving with no NEW before it. Binance stamps liquidation orders
        /// with the reserved <c>autoclose-</c> client id prefix, which is not our key shape.
        /// </summary>
        private static Execution LiquidationTrade(string clientOrderId = "autoclose-1700000000000")
        {
            var json = "{\"s\":\"BTCUSDT\",\"i\":\"ex-liq-1\",\"c\":\"" + clientOrderId + "\"," +
                       "\"t\":\"9100\",\"S\":\"SELL\",\"X\":\"FILLED\",\"x\":\"TRADE\",\"o\":\"MARKET\"," +
                       "\"T\":1597019583085,\"L\":60000,\"l\":5,\"n\":0,\"N\":\"USDT\"," +
                       "\"q\":5,\"p\":60000}";
            var execution = JsonConvert.DeserializeObject<Execution>(json);
            // Bypasses TryGetExecution (which stamps SecurityType from the event name), so the
            // spot shape this fixture simulates must be set explicitly here.
            execution.SecurityType = SecurityType.Crypto;
            return execution;
        }

        private static BinanceBrokerage NewBrokerage(out List<NewBrokerageOrderNotificationEventArgs> adopted,
            FakeOrderProcessor processor = null)
        {
            var brokerage = new BinanceBrokerage
            {
                CachedOrderIDs = new ConcurrentDictionary<int, QuantConnect.Orders.Order>()
            };

            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.NewYork));
            var transactions = new SecurityTransactionManager(null, securities);
            transactions.SetOrderProcessor(processor ?? new FakeOrderProcessor());

            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);
            SetSymbolMapper(brokerage);

            var adoptedLocal = new List<NewBrokerageOrderNotificationEventArgs>();
            brokerage.NewBrokerageOrderNotification += (_, e) => adoptedLocal.Add(e);
            adopted = adoptedLocal;

            return brokerage;
        }

        /// <summary>
        /// The regression: a fill for an order this engine never saw announced must still be
        /// adopted, or the position it moved never reaches the engine account.
        /// </summary>
        [Test]
        public void LiquidationTradeWithoutPrecedingNew_IsAdopted()
        {
            var brokerage = NewBrokerage(out var adopted);

            brokerage.OnFillOrder(LiquidationTrade());

            Assert.AreEqual(1, adopted.Count,
                "a TRADE with no NEW before it must still be adopted — dropping it leaves holdings behind the venue");
            Assert.AreEqual(-5m, adopted[0].Order.Quantity,
                "the adopted order carries the venue's quantity and side — a SELL liquidation is negative");
            Assert.IsTrue(adopted[0].Order.BrokerId.Contains("ex-liq-1"),
                "the venue order id must be the BrokerId so later fills of the same order resolve to it");
        }

        /// <summary>
        /// Once adopted, the next fill of the same venue order resolves through it instead of
        /// adopting a second time — two LEAN orders for one venue order double-count the position.
        /// </summary>
        [Test]
        public void SecondFillOfSameVenueOrder_DoesNotAdoptAgain()
        {
            var processor = new FakeOrderProcessor();
            var already = new MarketOrder(
                Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance), -5m, DateTime.UtcNow);
            already.BrokerId.Add("ex-liq-1");
            processor.AddOrder(already);

            var brokerage = NewBrokerage(out var adopted, processor);

            brokerage.OnFillOrder(LiquidationTrade());

            Assert.IsEmpty(adopted,
                "a venue order already adopted must not be adopted again — that would count it twice");
        }

        /// <summary>
        /// Reverse lock: a report carrying OUR key shape is never adopted. Adopting one would
        /// paper over the loudest alarm in the system — a ledger that lost a write, or a second
        /// writer on the same account — by inventing a fresh order for it.
        /// </summary>
        [Test]
        public void ReportWithOurKeyShape_IsNeverAdopted()
        {
            var brokerage = NewBrokerage(out var adopted);

            brokerage.OnFillOrder(LiquidationTrade(OrderKeyGenerator.Build(41, 7)));

            Assert.IsEmpty(adopted,
                "our own key shape with no ledger record is an alarm, not an adoption candidate");
        }
    }
}
