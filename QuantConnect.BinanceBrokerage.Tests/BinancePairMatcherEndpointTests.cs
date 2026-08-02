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
using QuantConnect.Brokerages.Binance;
using QuantConnect.Configuration;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// The endpoints <see cref="BinancePairMatcher"/> reads 24h volume from used to be
    /// compile-time constants, so a run configured entirely against demo hosts still reached
    /// production with no way to redirect it and nothing in the logs saying so.
    /// </summary>
    [TestFixture]
    public class BinancePairMatcherEndpointTests
    {
        private string _spot;
        private string _futures;

        [SetUp]
        public void SetUp()
        {
            // Config is process-wide; capture whatever the environment already had so a failing
            // assertion cannot leak a bogus endpoint into every test that runs after this one.
            _spot = Config.Get(BinancePairMatcher.SpotRestApiUrlKeyName);
            _futures = Config.Get(BinancePairMatcher.FuturesRestApiUrlKeyName);
        }

        [TearDown]
        public void TearDown()
        {
            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, _spot);
            Config.Set(BinancePairMatcher.FuturesRestApiUrlKeyName, _futures);
        }

        [Test]
        public void DefaultsToProductionWhenUnconfigured()
        {
            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, string.Empty);
            Config.Set(BinancePairMatcher.FuturesRestApiUrlKeyName, string.Empty);

            // Production by design, not by omission: 24h ticker statistics are public market
            // data, and the demo endpoint reports a flat zero volume for hundreds of symbols
            // that trade in size, which would silently shrink the selected universe. See the
            // remarks on BinancePairMatcher.SpotRestApiUrl for the measured numbers.
            Assert.AreEqual("https://api.binance.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://fapi.binance.com", BinancePairMatcher.FuturesRestApiUrl);
        }

        [Test]
        public void ConfiguredEndpointsOverrideTheDefaults()
        {
            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, "https://demo-api.binance.com");
            Config.Set(BinancePairMatcher.FuturesRestApiUrlKeyName, "https://demo-fapi.binance.com");

            Assert.AreEqual("https://demo-api.binance.com", BinancePairMatcher.SpotRestApiUrl);
            Assert.AreEqual("https://demo-fapi.binance.com", BinancePairMatcher.FuturesRestApiUrl);
        }

        [Test]
        public void BlankConfigValueFallsBackToTheDefault()
        {
            // config.json is full of empty-string placeholders, so a key added and left blank is
            // a likely half-finished edit. Config.Get hands back that empty string rather than
            // its default, which would reach RestClient as an empty base URL and surface as
            // "no pairs matched" instead of as a configuration error.
            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, "   ");

            Assert.AreEqual("https://api.binance.com", BinancePairMatcher.SpotRestApiUrl);
        }

        [Test]
        public void EndpointsAreReadPerCallSoConfigChangesTakeEffect()
        {
            // A cached-at-startup value would make the keys look configurable while ignoring any
            // environment selected after this class was first touched.
            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, "https://first.example.com");
            Assert.AreEqual("https://first.example.com", BinancePairMatcher.SpotRestApiUrl);

            Config.Set(BinancePairMatcher.SpotRestApiUrlKeyName, "https://second.example.com");
            Assert.AreEqual("https://second.example.com", BinancePairMatcher.SpotRestApiUrl);
        }
    }
}
