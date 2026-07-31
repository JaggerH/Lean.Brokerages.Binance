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
using QuantConnect.Logging;

namespace QuantConnect.Brokerages.Binance.Tests
{
    [TestFixture]
    public class BinancePairMatcherTests
    {
        [Test]
        public void GetSpotFuturePairs_PrintsResults()
        {
            // Get spot-future pairs with default volume threshold
            var pairs = BinancePairMatcher.GetSpotFuturePairs();

            // 1. Print total count
            Log.Trace($"=== BinancePairMatcher.GetSpotFuturePairs Results ===");
            Log.Trace($"Total pairs found: {pairs.Count}");
            Log.Trace("");

            // 2. Print first 3 pairs
            Log.Trace("Top 3 pairs by volume:");
            foreach (var (spot, futures) in pairs.Take(3))
            {
                Log.Trace($"  Spot: {spot.Value} ({spot.SecurityType}, {spot.ID.Market})");
                Log.Trace($"  Futures: {futures.Value} ({futures.SecurityType}, {futures.ID.Market})");
                Log.Trace("");
            }

            // Assert that we got some results
            Assert.That(pairs.Count, Is.GreaterThan(0), "Should find at least one spot-future pair");
        }

        [Test]
        public void GetSpotFuturePairs_WithCustomVolume_PrintsResults()
        {
            // Test with a higher volume threshold
            var minVolume = 1000000m; // 1M USDT
            var pairs = BinancePairMatcher.GetSpotFuturePairs(minVolume);

            Log.Trace($"=== BinancePairMatcher.GetSpotFuturePairs (minVolume={minVolume:N0} USDT) ===");
            Log.Trace($"Total pairs found: {pairs.Count}");
            Log.Trace("");

            Log.Trace("Top 3 pairs by volume:");
            foreach (var (spot, futures) in pairs.Take(3))
            {
                Log.Trace($"  Spot: {spot.Value} ({spot.SecurityType}, {spot.ID.Market})");
                Log.Trace($"  Futures: {futures.Value} ({futures.SecurityType}, {futures.ID.Market})");
                Log.Trace("");
            }
        }
    }
}
