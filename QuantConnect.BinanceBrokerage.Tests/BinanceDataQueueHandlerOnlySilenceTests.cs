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
using System.Linq;
using System.Reflection;
using Moq;
using NUnit.Framework;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Orders.Ledger;
using QuantConnect.Securities;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Same shape as OKXDataQueueHandlerOnlySilenceTests, and deliberately so - both brokerages sit
    /// in the same <c>data-queue-handler</c> list and the engine builds a second, market-data-only
    /// instance of each. That instance has no algorithm, no ledger and no orders of its own, so it
    /// must not process private order reports and must not alarm about them; a real trading
    /// instance whose ledger failed to wire up must still alarm. The criterion is how the instance
    /// was built (was an algorithm injected), NOT whether a ledger is present - the latter is true
    /// of both states and would silence the signal along with the noise.
    ///
    /// Binance already avoided the false alarms by accident: <c>Initialize</c> only allocates a
    /// listen key when an algorithm is present, so the market-data instance never connects the user
    /// data stream. These tests pin the intent to the boundary instead of to that coincidence.
    /// </summary>
    [TestFixture]
    public class BinanceDataQueueHandlerOnlySilenceTests
    {
        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

        /// <summary>An executionReport for a fill on an order carrying our own client order id shape.</summary>
        private static WebSocketMessage OurFillReport() => new WebSocketMessage(null,
            new WebSocketClientWrapper.TextMessage
            {
                Message = "{\"e\":\"executionReport\",\"s\":\"BTCUSDT\",\"i\":\"ex-unknown\"," +
                          "\"c\":\"" + OrderKeyGenerator.Build(41, 7) + "\",\"t\":\"9001\",\"S\":\"BUY\"," +
                          "\"X\":\"FILLED\",\"x\":\"TRADE\",\"T\":1597019583085,\"L\":117000,\"l\":0.00016," +
                          "\"n\":0,\"q\":0.00016,\"p\":117000}"
            });

        private static List<BrokerageMessageEvent> Capture(BinanceBrokerage brokerage)
        {
            var messages = new List<BrokerageMessageEvent>();
            brokerage.Message += (_, e) => messages.Add(e);
            return messages;
        }

        [Test]
        public void MarketDataOnlyInstance_PrivateOrderReport_RaisesNoMessage()
        {
            // No algorithm — the SetJob/SetJobInit(algorithm: null) construction shape.
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var messages = Capture(brokerage);

            brokerage.OnUserMessage(OurFillReport());

            Assert.IsEmpty(messages,
                "an instance that places no orders has no ledger to miss a record — alarming on every order " +
                "the trading instance places is pure noise, and noise is how a real halt signal gets ignored");
        }

        /// <summary>
        /// The signal that must survive: a real trading instance whose ledger never wired up. Same
        /// report, same absent ledger, opposite verdict - which is why <c>Ledger == null</c> cannot
        /// be the criterion.
        /// </summary>
        [Test]
        public void TradingInstanceWithoutLedger_PrivateOrderReport_StillRaisesUnknownOwnClientOrderId()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };

            // A plain algorithm (not AIAlgorithm): it trades, but nothing supplies an OrderLedger.
            // Transactions must really answer, or the test measures a NullReferenceException.
            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.NewYork));
            var transactions = new SecurityTransactionManager(null, securities);
            transactions.SetOrderProcessor(orderProcessor.Object);

            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            var messages = Capture(brokerage);

            brokerage.OnUserMessage(OurFillReport());

            Assert.AreEqual(1, messages.Count(m => m.Code == "UnknownOwnClientOrderId"),
                "this instance really does trade — a report carrying our key shape that its ledger cannot " +
                "account for is the halt-level signal this whole design exists to raise");
        }
    }
}
