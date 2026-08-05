/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2026 QuantConnect Corporation.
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
using System.Reflection;
using Moq;
using NUnit.Framework;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Broker ids are unique only WITHIN one brokerage. When several venues run behind a
    /// composite brokerage, two of them can hand Lean the same id string, so resolving an
    /// inbound fill by id alone is ambiguous. <see cref="BinanceBrokerage.GetLeanOrder"/>
    /// therefore filters on the message's symbol - the same disambiguation
    /// ReconcilableBrokerageTransactionHandler.cs:361 uses - and must never throw, because it
    /// runs on the websocket thread where an exception costs the fill entirely.
    /// </summary>
    [TestFixture]
    public class BinanceGetLeanOrderTests
    {
        private const string SharedBrokerId = "999";

        private static readonly Symbol BinanceSymbol =
            Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);

        private static readonly Symbol OtherVenueSymbol =
            Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Coinbase);

        /// <summary>
        /// Builds a brokerage whose algorithm reports <paramref name="orders"/> for any broker id
        /// lookup. The algorithm is injected by reflection: BinanceBrokerage only assigns
        /// <c>_algorithm</c> from its live-trading constructor, which would need real credentials
        /// and a socket.
        /// </summary>
        private static BinanceBrokerage CreateBrokerage(params Order[] orders)
        {
            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor
                .Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>()))
                .Returns(new List<Order>(orders));

            var algorithm = new Mock<IAlgorithm>();
            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.NewYork));
            var transactions = new SecurityTransactionManager(algorithm.Object, securities);
            transactions.SetOrderProcessor(orderProcessor.Object);
            algorithm.Setup(x => x.Transactions).Returns(transactions);

            var brokerage = new BinanceBrokerage();
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm.Object);
            return brokerage;
        }

        // Order.Id / Order.BrokerId have internal setters this assembly cannot reach, and neither
        // matters here: the lookup by id is mocked, so what the orders carry is irrelevant - only
        // their Symbol is read by the code under test.
        private static Order NewOrder(Symbol symbol) =>
            new MarketOrder(symbol, 1m, new DateTime(2026, 8, 2));

        [Test]
        public void CollidingBrokerId_ResolvesTheOrderMatchingTheSymbol()
        {
            var binanceOrder = NewOrder(BinanceSymbol);
            var otherOrder = NewOrder(OtherVenueSymbol);
            using var brokerage = CreateBrokerage(otherOrder, binanceOrder);

            var resolved = brokerage.GetLeanOrder(SharedBrokerId, null, BinanceSymbol);

            Assert.AreSame(binanceOrder, resolved,
                "A shared broker id must resolve to the order whose symbol matches the incoming " +
                "message, not to whichever order happens to come first.");
        }

        [Test]
        public void CollidingBrokerId_DoesNotThrow()
        {
            // Regression: this used to end in SingleOrDefault(), which throws on more than one
            // match. OnFillOrder's catch rethrows on the websocket thread, so the throw did not
            // just mis-resolve the fill - it lost it.
            using var brokerage = CreateBrokerage(NewOrder(OtherVenueSymbol), NewOrder(BinanceSymbol));

            Assert.DoesNotThrow(() => brokerage.GetLeanOrder(SharedBrokerId, null, BinanceSymbol));
            Assert.DoesNotThrow(() => brokerage.GetLeanOrder(SharedBrokerId, null, null));
        }

        [Test]
        public void UnmappableSymbol_StillResolvesById()
        {
            // A null symbol means the ticker could not be mapped. Falling back to an id-only match
            // is better than dropping the message.
            var order = NewOrder(BinanceSymbol);
            using var brokerage = CreateBrokerage(order);

            Assert.AreSame(order, brokerage.GetLeanOrder(SharedBrokerId, null, null));
        }

        [Test]
        public void NoOrderForThisSymbol_ReturnsNull()
        {
            using var brokerage = CreateBrokerage(NewOrder(OtherVenueSymbol));

            Assert.IsNull(brokerage.GetLeanOrder(SharedBrokerId, null, BinanceSymbol),
                "An id owned by another venue's order must not be matched onto this venue.");
        }

        [TestCase("")]
        [TestCase(null)]
        [TestCase("0")]
        public void EmptyOrAlgoPlaceholderId_ReturnsNullWithoutLookup(string brokerageOrderId)
        {
            using var brokerage = CreateBrokerage(NewOrder(BinanceSymbol));

            Assert.IsNull(brokerage.GetLeanOrder(brokerageOrderId, null, BinanceSymbol));
        }
    }
}
