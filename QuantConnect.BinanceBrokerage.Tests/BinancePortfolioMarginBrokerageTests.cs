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
using Newtonsoft.Json.Linq;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Logging;
using QuantConnect.Packets;

namespace QuantConnect.Tests.Brokerages.Binance
{
    [TestFixture]
    public class BinancePortfolioMarginBrokerageTests
    {
        [SetUp]
        public void ResetPlane() => QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Reset();

        [Test]
        public void MarginSlotMapsTheAccountFigures_AndUniMmrIsALevelNotARate()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            brokerage.WritePortfolioMarginMargin(
                new PortfolioMarginAccount { ActualEquity = 1000m, AccountEquity = 1010m, TotalAvailableBalance = 700m,
                    AccountInitialMargin = 200m, AccountMaintMargin = 100m, UniMmr = 5.2m },
                new[] { new PortfolioMarginBalance { Asset = "USDT", TotalWalletBalance = 900m, CrossMarginBorrowed = 50m, UmWalletBalance = -20m } },
                NoPrices);

            Assert.IsTrue(QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(1000m, margin.TotalEquity);
            Assert.AreEqual(1010m, margin.MarginBalance);
            Assert.AreEqual(700m, margin.AvailableMargin);
            Assert.AreEqual(200m, margin.InitialMarginUsed);
            Assert.AreEqual(100m, margin.MaintenanceMarginUsed);
            Assert.AreEqual(5.2m, margin.MaintenanceMarginRate, "uniMMR is a level ratio filed in the rate field, same caveat as cross margin");
            Assert.AreEqual(70m, margin.TotalLiability, "borrowed 50 plus the 20 the UM wallet is under water");
        }

        [Test]
        public void MarginSlotIsNotWrittenWhenAvailableOrEquityIsMissing()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            brokerage.WritePortfolioMarginMargin(new PortfolioMarginAccount { ActualEquity = 1000m }, new PortfolioMarginBalance[0], NoPrices);
            Assert.IsFalse(QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _));

            brokerage.WritePortfolioMarginMargin(new PortfolioMarginAccount { TotalAvailableBalance = 700m }, new PortfolioMarginBalance[0], NoPrices);
            Assert.IsFalse(QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _));
        }

        /// <summary>
        /// Owing the base coin is the designed state of a short spot leg (AUTO_BORROW_REPAY borrows
        /// BTC). It must be priced into the liability, not stall the write.
        /// </summary>
        [Test]
        public void OwedNonUsdtAssetIsPricedIntoTheLiability()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            brokerage.WritePortfolioMarginMargin(
                new PortfolioMarginAccount { ActualEquity = 1000m, TotalAvailableBalance = 700m },
                new[]
                {
                    new PortfolioMarginBalance { Asset = "USDT", CrossMarginBorrowed = 50m },
                    new PortfolioMarginBalance { Asset = "BTC", CrossMarginBorrowed = 0.001m }
                },
                asset => asset == "BTC" ? 60000m : 0m);

            Assert.IsTrue(QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(110m, margin.TotalLiability, "50 USDT owed plus 0.001 BTC at 60000");
        }

        /// <summary>
        /// No price for an owed asset costs only that asset's share of the liability. Equity /
        /// available / IM / MM are the venue's own numbers and are written regardless — a stalled
        /// slot would size the next order off a pre-short snapshot.
        /// </summary>
        [Test]
        public void UnpricedOwedAssetIsLeftOutOfTheLiability_SlotStillWritten()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            brokerage.WritePortfolioMarginMargin(
                new PortfolioMarginAccount { ActualEquity = 1000m, TotalAvailableBalance = 700m, AccountInitialMargin = 200m },
                new[]
                {
                    new PortfolioMarginBalance { Asset = "USDT", CrossMarginBorrowed = 50m },
                    new PortfolioMarginBalance { Asset = "BTC", CrossMarginBorrowed = 0.001m }
                },
                NoPrices);

            Assert.IsTrue(QuantConnect.Securities.UnifiedMargin.BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin),
                "an unpriced liability must not leave the slot stale");
            Assert.AreEqual(700m, margin.AvailableMargin);
            Assert.AreEqual(1000m, margin.TotalEquity);
            Assert.AreEqual(200m, margin.InitialMarginUsed);
            Assert.AreEqual(50m, margin.TotalLiability, "the BTC owed could not be priced and is excluded; the USDT owed stays");
        }

        private static decimal NoPrices(string asset) => 0m;

        [Test]
        public void CarriesBothProductsOnTheOneMarketKey()
        {
            // The full constructor runs Initialize (symbol mapper, stream managers); nothing connects
            // until Subscribe, so empty hosts and a null algorithm keep this off the network.
            using var brokerage = new BinancePortfolioMarginBrokerage("", "", "", "", "", "", "", "", null, null, null);
            CollectionAssert.AreEquivalent(new[] { SecurityType.Crypto, SecurityType.CryptoFuture }, brokerage.ProductsForTest);
            Assert.IsTrue(brokerage.CanSubscribeForTest(Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance)));
            Assert.IsTrue(brokerage.CanSubscribeForTest(Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance)));
            Assert.IsFalse(brokerage.CanSubscribeForTest(Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.OKX)));
        }

        [Test]
        public void CoinMarginedReportsAreRefusedOutLoud()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            var cm = JObject.Parse("{\"e\":\"ORDER_TRADE_UPDATE\",\"fs\":\"CM\",\"o\":{\"s\":\"BTCUSD_PERP\",\"c\":\"c\",\"i\":1,\"x\":\"NEW\",\"X\":\"NEW\"}}");
            BinanceBrokerage.TryGetExecution(cm, out var execution, out _);

            var previous = Log.LogHandler;
            var captured = new QueueLogHandler();
            Log.LogHandler = captured;
            try
            {
                Assert.IsFalse(brokerage.ShouldHandleForTest(execution));
            }
            finally
            {
                Log.LogHandler = previous;
            }
            // "Out loud": a dropped report must leave an Error naming the product and the symbol.
            var error = captured.Logs.SingleOrDefault(entry => entry.MessageType == LogType.Error);
            Assert.IsNotNull(error, "dropping a CM report logged no Error");
            StringAssert.Contains("CM", error.Message);
            StringAssert.Contains("BTCUSD_PERP", error.Message);

            var um = JObject.Parse("{\"e\":\"ORDER_TRADE_UPDATE\",\"fs\":\"UM\",\"o\":{\"s\":\"BTCUSDT\",\"c\":\"c\",\"i\":1,\"x\":\"NEW\",\"X\":\"NEW\"}}");
            BinanceBrokerage.TryGetExecution(um, out execution, out _);
            Assert.IsTrue(brokerage.ShouldHandleForTest(execution));
        }

        [Test]
        public void SetJobNamesTheMissingKeys()
        {
            var job = new LiveNodePacket { BrokerageData = { ["binance-api-key"] = "k", ["binance-api-secret"] = "s" } };
            var exception = Assert.Throws<ArgumentException>(() => new SyncProbe().InitFromJob(job));
            StringAssert.Contains("binance-pm-api-url", exception.Message);
            StringAssert.Contains("binance-futures-websocket-url", exception.Message);
            StringAssert.DoesNotContain("binance-api-key", exception.Message);
        }

        [Test]
        public void AdoptedUmOrderKeepsItsProduct()
        {
            // An external UM order is adopted through MapExecutionToOpenOrder; without the product
            // on the OpenOrder, TryCreateLeanOrder would fall back to this instance's primary
            // product (Crypto) and file a perpetual as a spot order.
            var um = JObject.Parse("{\"e\":\"ORDER_TRADE_UPDATE\",\"fs\":\"UM\",\"o\":{\"s\":\"BTCUSDT\",\"c\":\"c\",\"i\":1,\"x\":\"NEW\",\"X\":\"NEW\"}}");
            Assert.IsTrue(BinanceBrokerage.TryGetExecution(um, out var execution, out _));
            Assert.AreEqual(SecurityType.CryptoFuture, execution.MapExecutionToOpenOrder().SecurityType);
        }

        [Test]
        public void ConnectSyncsTradingRulesEvenWhenTheBaseWouldReturnEarly()
        {
            // No API client (DQH-only shape): the base reports IsConnected and its Connect() returns
            // before its own sync. The PM override must still sync — two products' rules depend on it.
            var brokerage = new SyncProbe();
            brokerage.Connect();
            Assert.IsTrue(brokerage.Synced);
        }

        private sealed class SyncProbe : BinancePortfolioMarginBrokerage
        {
            public bool Synced { get; private set; }
            protected override void SyncSymbolProperties() => Synced = true;
            public void InitFromJob(LiveNodePacket job) => SetJobInit(job, null);
        }

        [Test]
        public void FactoryDefaultsPointAtTheThreeProductionHosts()
        {
            var data = new BinancePortfolioMarginBrokerageFactory().BrokerageData;
            Assert.AreEqual("https://papi.binance.com", data["binance-pm-api-url"]);
            Assert.AreEqual("wss://fstream.binance.com/pm/ws", data["binance-pm-websocket-url"]);
            Assert.AreEqual("https://api.binance.com", data["binance-spot-api-url"]);
            Assert.AreEqual("https://fapi.binance.com", data["binance-futures-api-url"]);
            Assert.AreEqual("wss://stream.binance.com:9443/ws", data["binance-spot-websocket-url"]);
            Assert.AreEqual("wss://fstream.binance.com/ws", data["binance-futures-websocket-url"]);
        }
    }
}
