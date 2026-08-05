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

using NUnit.Framework;
using QuantConnect.Orders.Ledger;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Sanity checks that the exact constraints BinanceBrokerage registers with the ledger
    /// (see BinanceBrokerage.SpotKeyConstraint / FuturesKeyConstraint) accept a key the ledger's
    /// own generator actually produces. This does not exercise BinanceBrokerage's wiring itself -
    /// see BinanceOrderLedgerWiringTests.cs for that.
    /// </summary>
    [TestFixture]
    public class OrderLedgerIntegrationTests
    {
        [Test]
        public void SpotConstraint_AcceptsGeneratedKey()
        {
            var spot = new OrderKeyConstraint(36, "^[a-zA-Z0-9_-]+$");
            Assert.DoesNotThrow(() => spot.Validate(OrderKeyGenerator.Build(1, 1), "binance-spot"));
        }

        [Test]
        public void FuturesConstraint_AcceptsGeneratedKey()
        {
            var futures = new OrderKeyConstraint(36, "^[\\.A-Z:/a-z0-9_-]+$");
            Assert.DoesNotThrow(() => futures.Validate(OrderKeyGenerator.Build(1, 1), "binance-futures"));
        }
    }
}
