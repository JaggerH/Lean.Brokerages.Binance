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

using System.Collections.Concurrent;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Orders;
using QuantConnect.Securities.UnifiedMargin;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// <c>listenKeyExpired</c> is the venue saying the private stream is about to die and a reconnect
    /// on the same key will be refused. It must be recognised at the message boundary and answered
    /// with a fresh key, not parsed as an execution and dropped on the floor.
    /// </summary>
    [TestFixture]
    public class BinanceListenKeyExpiredTests
    {
        [SetUp]
        public void Reset() => BrokerageDataService.Reset();

        [Test]
        public void ListenKeyExpiredTriggersAFreshKeyReconnect()
        {
            var brokerage = new Probe();

            brokerage.OnUserMessage(Message("{\"e\":\"listenKeyExpired\",\"E\":1576653824250,\"listenKey\":\"abc\"}"));

            Assert.AreEqual(1, brokerage.ExpiredCount, "the expiry must reach the reconnect hook exactly once");
        }

        [Test]
        public void OtherEventsDoNotTriggerTheReconnect()
        {
            var brokerage = new Probe();

            brokerage.OnUserMessage(Message("{\"e\":\"outboundAccountPosition\",\"E\":1564034571105,\"u\":1564034571073,\"B\":[]}"));

            Assert.AreEqual(0, brokerage.ExpiredCount);
        }

        private static WebSocketMessage Message(string json) => new WebSocketMessage(null,
            new WebSocketClientWrapper.TextMessage { Message = json });

        private sealed class Probe : BinanceBrokerage
        {
            public int ExpiredCount;

            public Probe()
            {
                CachedOrderIDs = new ConcurrentDictionary<int, Order>();
            }

            // The real hook closes and reopens the socket; there is none here, so only the decision is recorded.
            protected override void OnListenKeyExpired() => ExpiredCount++;
        }
    }
}
