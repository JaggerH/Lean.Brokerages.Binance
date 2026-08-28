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
using System.Linq;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Util;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Network: the Connect()-time sync reads exchangeInfo from the host the client trades against.
    /// These hit the public (unauthenticated) endpoints of each family on the TESTNET hosts, which is
    /// the environment the csv can never describe - the whole reason the sync exists.
    /// </summary>
    [TestFixture, Explicit("network")]
    public class BinanceExchangeInfoLiveTests
    {
        private static readonly RateGate NoOpRateGate = new RateGate(1000, TimeSpan.FromSeconds(1));

        [Test]
        public void SpotTestnet_PublishesBothFloors()
        {
            using var client = new BinanceGlobalSpotRestApiClient(null, null, "key", "secret", "https://testnet.binance.vision", NoOpRateGate);
            var rows = BinanceExchangeInfoParser.ParseSpot(Market.Binance, client.GetExchangeInfo()).ToList();

            Assert.Greater(rows.Count, 0);
            var btc = rows.Single(r => r.Key.Symbol == "BTCUSDT").Value;
            Assert.Greater(btc.MinimumOrderSize ?? 0m, 0m, "spot minNotional read");
            Assert.Greater(btc.MinimumOrderQuantity ?? 0m, 0m, "spot minQty read");
        }

        [Test]
        public void FuturesTestnet_PublishesBothFloors()
        {
            using var client = new BinanceFuturesRestApiClient(null, null, "key", "secret", "https://testnet.binancefuture.com", NoOpRateGate);
            var rows = BinanceExchangeInfoParser.ParseFutures(Market.Binance, client.GetExchangeInfo()).ToList();

            Assert.Greater(rows.Count, 0);
            var btc = rows.Single(r => r.Key.Symbol == "BTCUSDT").Value;
            Assert.Greater(btc.MinimumOrderSize ?? 0m, 0m, "futures 'notional' read");
            Assert.Greater(btc.MinimumOrderQuantity ?? 0m, 0m, "futures minQty read");
        }
    }
}
