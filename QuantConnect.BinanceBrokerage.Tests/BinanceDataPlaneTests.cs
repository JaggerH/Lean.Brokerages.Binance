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
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Binance writes into the process-level data plane the Python adjudicator reads: liveness
    /// stamps, per-currency balances, and venue-reported futures positions. Covered here:
    /// <list type="bullet">
    ///   <item><c>user-data</c> — stamped on every user-stream message, and only by an instance that
    ///   actually consumes that stream (a data-queue-handler-only instance must stay silent).</item>
    ///   <item>the venue key is the instance's own <c>MarketName</c>, never a Binance literal, so a
    ///   <see cref="BinanceUSBrokerage"/> cannot vouch for the <c>binance</c> venue.</item>
    ///   <item>the listen-key channel name follows the connection mode, because the name carries an
    ///   implied staleness threshold and the modes' probe intervals differ by 47x.</item>
    ///   <item>the 60s account sweep — balance fields taken per entry subtype, positions written as
    ///   the venue reports them, entries that dropped out of the reply zeroed, and both
    ///   <c>positions-snapshot</c> and <c>account-poll</c> stamped only after every write landed.
    ///   A half-finished sweep must overwrite nothing and stamp nothing.</item>
    /// </list>
    /// Spec: Lean docs/superpowers/specs/2026-08-28-venue-liveness-heartbeats-design.md and
    /// docs/superpowers/specs/2026-08-28-binance-ibkr-position-writes-design.md.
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

        private static Messages.SpotBalance Spot(string asset, decimal free, decimal locked) =>
            new() { Asset = asset, Free = free, Locked = locked };

        private static Messages.MarginBalance Margin(string asset, decimal free, decimal locked, decimal borrowed, decimal net) =>
            new() { Asset = asset, Free = free, Locked = locked, Borrowed = borrowed, NetAsset = net };

        private static Messages.FutureBalance Future(string asset, decimal available, decimal wallet) =>
            new() { Asset = asset, AvailableBalance = available, WalletBalance = wallet };

        private static Holding Perp(string ticker, decimal qty, decimal avg) => new()
        {
            Symbol = Symbol.Create(ticker, SecurityType.CryptoFuture, Market.Binance),
            Quantity = qty,
            AveragePrice = avg
        };

        private static Messages.BalanceEntry[] NoBalances() => Array.Empty<Messages.BalanceEntry>();

        private static List<Holding> NoHoldings() => new();

        /// <summary>
        /// Each balance subtype carries its equity in a different field. Reading <c>Free + Locked</c>
        /// off a cross-margin entry would report gross coins held while the strategy's own book
        /// carries the net — a short leg would read as a long one of the same size.
        /// </summary>
        [Test]
        public void SweepWritesBalancesByEntryKind()
        {
            var brokerage = TradingInstance();

            brokerage.SweepAccount(
                () => new Messages.BalanceEntry[] { Spot("BTC", 1m, 0.5m), Margin("ETH", 2m, 0m, 3m, -1m), Future("USDT", 80m, 100m) },
                NoHoldings);

            var plane = BrokerageDataService.Instance;

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "BTC", out var btc));
            Assert.AreEqual(1m, btc.AvailableBalance);
            Assert.AreEqual(0.5m, btc.FrozenBalance);
            Assert.AreEqual(1.5m, btc.Equity, "现货的净持币就是 Free + Locked");
            Assert.AreEqual(0m, btc.Borrowed);

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "ETH", out var eth));
            Assert.AreEqual(2m, eth.AvailableBalance);
            Assert.AreEqual(0m, eth.FrozenBalance);
            Assert.AreEqual(-1m, eth.Equity, "全仓杠杆的净持币是 NetAsset，空头为负——不能用 Free + Locked 顶替");
            Assert.AreEqual(3m, eth.Borrowed);

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "USDT", out var usdt));
            Assert.AreEqual(100m, usdt.Equity, "U 本位钱包的净值在 WalletBalance");
            Assert.AreEqual(80m, usdt.AvailableBalance, "U 本位的可用额在 availableBalance，不是 WalletBalance");
            Assert.AreEqual(0m, usdt.FrozenBalance,
                "/fapi/v2/account 的 assets 不报冻结额——不编数。拿 WalletBalance - AvailableBalance 去凑，" +
                "会把未实现盈亏和逐仓占用一起算成「冻结」");
            Assert.AreEqual(0m, usdt.Borrowed);

            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _));
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));
        }

        /// <summary>
        /// A portfolio-margin row's equity is NET of the cross-margin borrow, like the cross-margin
        /// branch's NetAsset: a short spot leg that borrowed 0.5 BTC and sold it holds 0 coins and
        /// owes 0.5, so it reads -0.5, not the gross +0.5 that totalWalletBalance alone would say.
        /// </summary>
        [Test]
        public void SweepWritesPortfolioMarginEquityNetOfBorrow()
        {
            var brokerage = TradingInstance();

            brokerage.SweepAccount(
                () => new Messages.BalanceEntry[]
                {
                    new Messages.PortfolioMarginBalance { Asset = "BTC", TotalWalletBalance = 0m, CrossMarginBorrowed = 0.5m, CrossMarginInterest = 0.0001m, CrossMarginFree = 0m },
                    new Messages.PortfolioMarginBalance { Asset = "USDT", TotalWalletBalance = 1000m, CrossMarginFree = 300m, CrossMarginLocked = 100m, UmWalletBalance = 600m, UmUnrealizedPnl = -20m }
                },
                NoHoldings);

            var plane = BrokerageDataService.Instance;

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "BTC", out var btc));
            Assert.AreEqual(-0.5001m, btc.Equity, "borrowed short leg: 0 held minus 0.5 borrowed minus interest");
            Assert.AreEqual(0.5m, btc.Borrowed);

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "USDT", out var usdt));
            Assert.AreEqual(980m, usdt.Equity, "both wallets net (1000, nothing borrowed) plus the UM open PnL (-20)");
            Assert.AreEqual(300m, usdt.AvailableBalance);
            Assert.AreEqual(100m, usdt.FrozenBalance);
        }

        [Test]
        public void SweepWritesHoldingsAsVenuePositions()
        {
            var brokerage = TradingInstance();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);

            brokerage.SweepAccount(NoBalances, () => new List<Holding> { Perp("BTCUSDT", 0.5m, 60000m) });

            Assert.IsTrue(BrokerageDataService.Instance.TryGetSecurityPosition(symbol, out var position));
            Assert.AreEqual(0.5m, position.Quantity);
            Assert.AreEqual(60000m, position.AveragePrice);
            Assert.AreEqual(BrokerageDataService.PositionChangeReason.Snapshot, position.ChangeReason,
                "一轮全量扫描是基线，不是某一次变化——记成 Unknown 会让读者以为这条来路不明");
            Assert.Less((DateTime.UtcNow - position.VenueTimeUtc).TotalSeconds, 5);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _));
        }

        /// <summary>
        /// A bad entry throws inside the write loop, after some writes have already landed. Those
        /// cannot be un-written, so what has to hold is: no stamp, and **every** entry now sitting in
        /// the data plane still tracked for zero-out — both the ones the last complete sweep reported
        /// and the ones this failed attempt wrote before it threw. Miss the second group and they
        /// become ghosts: no later sweep zeroes them, while that sweep's stamp tells the reconciler
        /// everything unreported is flat — so a stale number reads as a live position.
        /// </summary>
        [Test]
        public void FailedConversionStampsNothingAndKeepsEveryWrittenEntryTracked()
        {
            var brokerage = TradingInstance();
            var btcusdt = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
            var ethusdt = Symbol.Create("ETHUSDT", SecurityType.CryptoFuture, Market.Binance);

            brokerage.SweepAccount(
                () => new Messages.BalanceEntry[] { Spot("BTC", 1m, 0m) },
                () => new List<Holding> { Perp("BTCUSDT", 0.5m, 60000m) });

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var snapshotAt));
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out var pollAt));

            // ETH and ETHUSDT land first — neither was in the previous sweep — and then a holding
            // whose symbol never mapped throws: the data plane's dictionary rejects the null key.
            Assert.DoesNotThrow(() => brokerage.SweepAccount(
                () => new Messages.BalanceEntry[] { Spot("ETH", 7m, 0m) },
                () => new List<Holding> { Perp("ETHUSDT", 2m, 3000m), new Holding { Symbol = null, Quantity = 1m } }),
                "一条坏数据不能把 60s 定时器的回调打断——那会让整个探针从此哑掉");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var snapshotNow));
            Assert.AreEqual(snapshotAt, snapshotNow, "写到一半炸了不许盖 positions-snapshot");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out var pollNow));
            Assert.AreEqual(pollAt, pollNow, "写到一半炸了不许盖 account-poll");

            // 这一轮什么都没报：上一轮完整扫描的 BTC/BTCUSDT，以及失败那轮写进去的 ETH/ETHUSDT，都得被写零。
            brokerage.SweepAccount(NoBalances, NoHoldings);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "BTC", out var btc));
            Assert.AreEqual(0m, btc.Equity, "上一轮完整扫描的名单不能被失败的那轮清掉，否则平掉的仓再没人写零");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSecurityPosition(btcusdt, out var btcPosition));
            Assert.AreEqual(0m, btcPosition.Quantity);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "ETH", out var eth));
            Assert.AreEqual(0m, eth.Equity,
                "失败那轮写进去的条目也必须被记住——不然它没人写零，而这一轮的戳又在替它作保「名单外的都是平的」");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSecurityPosition(ethusdt, out var ethPosition));
            Assert.AreEqual(0m, ethPosition.Quantity,
                "同上：一条只被失败的扫描写过的持仓，会以旧数一直挂在数据面里被读成活仓");
        }

        /// <summary>
        /// The sweep hands its holdings list back so <c>GetAccountHoldings()</c> can answer from it
        /// rather than asking the venue again: for the futures clients both reads come off the same
        /// <c>/account</c> endpoint, and two reads a moment apart can disagree — leaving the engine
        /// seeded from one list while the data plane holds the other. On a skipped or failed sweep it
        /// returns null, which is the caller's signal that it has to ask for itself; returning an
        /// empty list there would say "the account is flat" on the strength of a read that failed.
        /// </summary>
        [Test]
        public void SweepReturnsWhatItReadAndNullWhenItDidNot()
        {
            var brokerage = TradingInstance();
            var read = new List<Holding> { Perp("BTCUSDT", 0.5m, 60000m) };

            Assert.AreSame(read, brokerage.SweepAccount(NoBalances, () => read),
                "扫描已经把持仓读回来了，调用方不该再去问一遍——同一个 /account 端点问两次，两次可能不一样");

            Assert.IsNull(brokerage.SweepAccount(() => throw new Exception("REST down"), () => read),
                "余额查询失败的那轮什么都没读到，返回空表等于替一个失败的读回答「账户是平的」");
            Assert.IsNull(brokerage.SweepAccount(NoBalances, () => throw new Exception("REST down")));
            Assert.IsNull(brokerage.SweepAccount(
                NoBalances,
                () => new List<Holding> { new Holding { Symbol = null, Quantity = 1m } }),
                "写到一半炸了的那轮同样不能拿来当答案");

            List<Holding> innerResult = null;
            var ran = false;
            brokerage.SweepAccount(
                () =>
                {
                    innerResult = brokerage.SweepAccount(NoBalances, () => { ran = true; return read; });
                    return NoBalances();
                },
                NoHoldings);
            Assert.IsFalse(ran);
            Assert.IsNull(innerResult, "被跳过的那轮没查过账户，它没有资格回答持仓是什么");
        }

        /// <summary>
        /// The field this reads has to be the one the venue actually sends. <c>FutureBalance</c>
        /// inherits <c>Free</c>/<c>Locked</c> from <see cref="Messages.BalanceEntry"/>, but the
        /// <c>/fapi/v2/account</c> <c>assets</c> payload carries neither — reading them yields a
        /// hard zero that looks exactly like a real zero balance. Pinned against a real fragment.
        /// </summary>
        [Test]
        public void FutureBalanceReadsAvailableBalanceFromThePayload()
        {
            var balance = JsonConvert.DeserializeObject<Messages.FutureBalance>(
                "{\"asset\":\"USDT\",\"walletBalance\":\"100.5\",\"availableBalance\":\"80.25\",\"unrealizedProfit\":\"0\"}");

            Assert.AreEqual("USDT", balance.Asset);
            Assert.AreEqual(100.5m, balance.WalletBalance);
            Assert.AreEqual(80.25m, balance.AvailableBalance);
            Assert.AreEqual(0m, balance.Free,
                "payload 里没有 free——继承来的这个字段永远是 0，拿它当可用额就是个恒零的假数");
            Assert.AreEqual(0m, balance.Locked);
        }

        /// <summary>
        /// The 60s timer thread and the engine's setup thread both call this. The second one in must
        /// return rather than write a second, interleaved set of numbers over the first one's.
        /// </summary>
        [Test]
        public void SweepAlreadyInProgressIsSkipped()
        {
            var brokerage = TradingInstance();
            var innerRan = false;

            brokerage.SweepAccount(
                () =>
                {
                    // Re-entering from inside the first sweep is the same shape as a second thread
                    // arriving mid-sweep, minus the timing race.
                    brokerage.SweepAccount(
                        () => { innerRan = true; return new Messages.BalanceEntry[] { Spot("ETH", 9m, 0m) }; },
                        NoHoldings);
                    return new Messages.BalanceEntry[] { Spot("BTC", 1m, 0m) };
                },
                NoHoldings);

            Assert.IsFalse(innerRan, "已经有一轮在跑，第二个调用者要直接返回，不许再查一遍账户");
            Assert.IsFalse(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "ETH", out _),
                "被跳过的那轮不许写任何数");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "BTC", out _),
                "外层那轮照常跑完");
        }

        /// <summary>
        /// The REST replies only carry non-zero entries, so a leg that was closed since the last
        /// sweep simply stops appearing. Leaving the old number in place would make a flat position
        /// read as still open forever — the reconciler would compare against a stale ghost and pass.
        /// </summary>
        [Test]
        public void SweepZeroesEntriesThatDroppedOut()
        {
            var brokerage = TradingInstance();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);

            brokerage.SweepAccount(
                () => new Messages.BalanceEntry[] { Spot("BTC", 1m, 0m) },
                () => new List<Holding> { Perp("BTCUSDT", 0.5m, 60000m) });

            brokerage.SweepAccount(NoBalances, NoHoldings);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "BTC", out var btc));
            Assert.AreEqual(0m, btc.Equity);
            Assert.AreEqual(0m, btc.AvailableBalance);
            Assert.AreEqual(0m, btc.FrozenBalance);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetSecurityPosition(symbol, out var position));
            Assert.AreEqual(0m, position.Quantity, "上一轮报过、这一轮没报的持仓必须写零，否则平掉的仓在数据面里永远是旧数");
        }

        /// <summary>
        /// A failed sweep must leave the previous complete picture untouched: no stamps, and no
        /// zero-outs either. Zeroing on failure would turn "REST 挂了" into "交易所说平了" — the
        /// one reading a reconciler must never make on its own.
        /// </summary>
        [Test]
        public void FailedSweepStampsNothingAndKeepsLastCompleteData()
        {
            var brokerage = TradingInstance();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);

            brokerage.SweepAccount(
                () => new Messages.BalanceEntry[] { Spot("BTC", 1m, 0m) },
                () => new List<Holding> { Perp("BTCUSDT", 0.5m, 60000m) });

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var snapshotAt));
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out var pollAt));

            brokerage.SweepAccount(() => throw new Exception("REST down"), NoHoldings);
            AssertLastCompleteSweepSurvived(symbol, snapshotAt, pollAt);

            brokerage.SweepAccount(NoBalances, () => throw new Exception("REST down"));
            AssertLastCompleteSweepSurvived(symbol, snapshotAt, pollAt);

            brokerage.SweepAccount(() => null, NoHoldings);
            AssertLastCompleteSweepSurvived(symbol, snapshotAt, pollAt);

            brokerage.SweepAccount(NoBalances, () => null);
            AssertLastCompleteSweepSurvived(symbol, snapshotAt, pollAt);
        }

        private static void AssertLastCompleteSweepSurvived(Symbol symbol, DateTime snapshotAt, DateTime pollAt)
        {
            var plane = BrokerageDataService.Instance;

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "BTC", out var btc));
            Assert.AreEqual(1m, btc.Equity, "扫描失败不许把上一份完整数据写成零——那是把「没查到」冒充成「交易所说平了」");

            Assert.IsTrue(plane.TryGetSecurityPosition(symbol, out var position));
            Assert.AreEqual(0.5m, position.Quantity);

            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var snapshotNow));
            Assert.AreEqual(snapshotAt, snapshotNow, "半份数据不许盖 positions-snapshot");
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "account-poll", out var pollNow));
            Assert.AreEqual(pollAt, pollNow, "半份数据不许盖 account-poll");
        }

        /// <summary>
        /// A genuinely flat account still has to be vouched for: without the stamps the adjudicator
        /// reads the whole venue as "没验到" and never converges.
        /// </summary>
        [Test]
        public void EmptyButSuccessfulSweepStillStamps()
        {
            var brokerage = TradingInstance();

            brokerage.SweepAccount(NoBalances, NoHoldings);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out var at));
            Assert.Less((DateTime.UtcNow - at).TotalSeconds, 5);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));
        }

        /// <summary>
        /// The venue key is the instance's own <c>MarketName</c>. A Binance.US sweep filed under
        /// <c>binance</c> would have one account's balances vouching for another's.
        /// </summary>
        [Test]
        public void SweepUsesTheInstanceMarketName()
        {
            var brokerage = TradingInstance(new BinanceUSBrokerage());

            brokerage.SweepAccount(() => new Messages.BalanceEntry[] { Spot("BTC", 1m, 0m) }, NoHoldings);

            var plane = BrokerageDataService.Instance;
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.BinanceUS, "positions-snapshot", out _));
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.BinanceUS, "account-poll", out _));
            Assert.IsFalse(plane.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _));
            Assert.IsFalse(plane.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));

            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.BinanceUS, "BTC", out _));
            Assert.IsFalse(plane.TryGetCurrencyBalance(Market.Binance, "BTC", out _));
        }

        // ====================================================================
        // Cross margin -> margin slot
        // spec: Lean docs/superpowers/specs/2026-08-28-binance-ibkr-margin-slot-design.md
        // ====================================================================

        private static SecurityManager SecuritiesOf(BinanceBrokerage brokerage) =>
            ((IAlgorithm)typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .GetValue(brokerage)).Securities;

        /// <summary>
        /// Subscribes one cross-margin pair on the instance's algorithm. The set of assets whose
        /// borrowable amount has to be asked for comes off these securities, so a test that wants
        /// BTC in that set has to put a BTC pair here.
        /// </summary>
        private static void AddCryptoPair(BinanceBrokerage brokerage, string market, string baseCurrency, string quoteCurrency, decimal price)
        {
            var symbol = Symbol.Create($"{baseCurrency}{quoteCurrency}", SecurityType.Crypto, market);
            var config = new SubscriptionDataConfig(typeof(TradeBar), symbol, Resolution.Minute,
                TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new QuantConnect.Securities.Crypto.Crypto(
                SecurityExchangeHours.AlwaysOpen(TimeZones.Utc),
                new Cash(quoteCurrency, 0m, 1m),
                new Cash(baseCurrency, 0m, 0m),
                config,
                SymbolProperties.GetDefault(quoteCurrency),
                new CashBook(),
                RegisteredSecurityDataTypesProvider.Null);
            security.SetMarketPrice(new Tick { Symbol = symbol, Value = price, Time = DateTime.UtcNow });
            SecuritiesOf(brokerage).Add(symbol, security);
        }

        private static Messages.AccountInformation MarginAccount(bool borrowEnabled, params Messages.BalanceEntry[] balances) =>
            new()
            {
                BorrowEnabled = borrowEnabled,
                MarginLevel = 3.1m,
                CollateralMarginLevel = 2.9m,
                TotalCollateralValueInUSDT = 10000m,
                AccountType = "MARGIN_1",
                Balances = balances
            };

        private static Func<string, Messages.MaxBorrowable> Borrowable(params (string Asset, decimal Amount)[] amounts) =>
            asset =>
            {
                foreach (var entry in amounts)
                {
                    if (entry.Asset == asset)
                    {
                        return new Messages.MaxBorrowable { Amount = entry.Amount, BorrowLimit = entry.Amount * 10m };
                    }
                }
                return null;
            };

        private static Func<string, decimal> Prices(params (string Asset, decimal Price)[] prices) =>
            asset =>
            {
                foreach (var entry in prices)
                {
                    if (entry.Asset == asset)
                    {
                        return entry.Price;
                    }
                }
                return 0m;
            };

        /// <summary>
        /// The short leg borrows the BASE coin, and that pool can be far smaller than the quote
        /// side's. Reporting the larger of the two as buying power gets the short order rejected by
        /// the venue after the long leg is already on — so the account-wide number is the MINIMUM
        /// over every asset this strategy might have to spend, priced in the quote currency. Per
        /// asset that capacity is own free balance PLUS the borrowable headroom: <c>maxBorrowable</c>
        /// is what can be borrowed ON TOP of what the account already holds.
        /// </summary>
        [Test]
        public void CrossMarginAvailableIsTheSmallerOfQuoteAndBaseBorrowables()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);

            var account = MarginAccount(true,
                Margin("USDT", 8000m, 0m, 0m, 8000m),
                Margin("BTC", 0.05m, 0m, 0.02m, 0.05m));

            brokerage.WriteCrossMarginMargin(
                account,
                Borrowable(("USDT", 5000m), ("BTC", 0.04m)),
                Prices(("USDT", 1m), ("BTC", 60000m)),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(5400m, margin.AvailableMargin,
                "BTC 侧 = (自有 0.05 + 可借 0.04) * 60000 = 5400，比 USDT 侧的 8000 + 5000 小；" +
                "报大的那个会让做空腿在下单时被拒。可借额是「额外」还能借多少，自有余额同样能花，" +
                "只报可借额会把一个握着 8000 USDT 的账户说成只能动用借来的那部分");
            Assert.AreEqual(11000m, margin.TotalEquity, "净持币按 quote 计价之和：8000 + 0.05 * 60000");
            Assert.AreEqual(1200m, margin.TotalLiability, "借出的 0.02 BTC 按 60000 折 1200");
            Assert.AreEqual(10000m, margin.MarginBalance, "MarginBalance 直接取 TotalCollateralValueInUSDT，不自己算折扣");
            Assert.AreEqual(3.1m, margin.MaintenanceMarginRate, "Binance 这一栏装的是 marginLevel（水平比值）");
            Assert.AreEqual(2.9m, margin.InitialMarginRate, "Binance 这一栏装的是 collateralMarginLevel（水平比值）");
            Assert.AreEqual(0m, margin.InitialMarginUsed, "Binance 不报占用保证金——不编数");
            Assert.AreEqual(0m, margin.MaintenanceMarginUsed, "同上");
            Assert.Less((DateTime.UtcNow - margin.LastUpdated).TotalSeconds, 5);
        }

        /// <summary>
        /// Borrowing switched off drops the borrowable term only. The account's own free balances are
        /// still spendable, so reporting a flat zero would park a funded account; and the venue is not
        /// asked for borrowable amounts it has already refused.
        /// </summary>
        [Test]
        public void CrossMarginBorrowDisabledCountsOwnFundsOnly()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);

            brokerage.WriteCrossMarginMargin(
                MarginAccount(false, Margin("USDT", 8000m, 0m, 0m, 8000m), Margin("BTC", 0.05m, 0m, 0m, 0.05m)),
                _ => throw new Exception("maxBorrowable must not be asked when borrowing is disabled"),
                Prices(("USDT", 1m), ("BTC", 60000m)),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(3000m, margin.AvailableMargin,
                "不让借不等于不能花自己的：BTC 侧自有 0.05 * 60000 = 3000，是两侧里小的那个");
            Assert.AreEqual(11000m, margin.TotalEquity, "权益/负债照写");
        }

        /// <summary>
        /// A missing price makes every converted number short by exactly the leg nobody could price,
        /// and the reader has no way to tell a short number from a real one. Writing nothing is the
        /// loud outcome: the slot goes stale and the composite layer falls back to its own estimate.
        /// </summary>
        [Test]
        public void CrossMarginMissingPriceWritesNothing()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);

            brokerage.WriteCrossMarginMargin(
                MarginAccount(true, Margin("USDT", 8000m, 0m, 0m, 8000m), Margin("BTC", 0.05m, 0m, 0.02m, 0.05m)),
                Borrowable(("USDT", 5000m), ("BTC", 0.04m)),
                Prices(("USDT", 1m)),
                "USDT");

            Assert.IsFalse(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _),
                "BTC 没价格就换算不出来，写一个少一截的可用额比不写更危险");
        }

        /// <summary>
        /// The margin write hangs off the same sweep as balances and positions, but it is the only
        /// one of the three that depends on extra requests. A failure there must not cost the sweep
        /// its stamps — those vouch for the balance/position writes, which already landed.
        /// </summary>
        [Test]
        public void CrossMarginMaxBorrowableFailureWritesNothingButSweepStillStamps()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);
            var account = MarginAccount(true, Margin("USDT", 8000m, 0m, 0m, 8000m));
            var prices = Prices(("USDT", 1m), ("BTC", 60000m));

            brokerage.SweepAccount(
                () => account.Balances,
                NoHoldings,
                () => brokerage.WriteCrossMarginMargin(account, _ => throw new Exception("maxBorrowable down"), prices, "USDT"));

            var plane = BrokerageDataService.Instance;
            Assert.IsFalse(plane.TryGetMargin(Market.Binance, out _), "maxBorrowable 抛错的那轮不写 margin");
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _),
                "margin 写不成不影响余额/持仓——它们已经写进去了，戳照盖");
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));
            Assert.IsTrue(plane.TryGetCurrencyBalance(Market.Binance, "USDT", out _));

            // Same for an empty reply: no exception, just nothing to read.
            brokerage.SweepAccount(
                () => account.Balances,
                NoHoldings,
                () => brokerage.WriteCrossMarginMargin(account, _ => null, prices, "USDT"));

            Assert.IsFalse(plane.TryGetMargin(Market.Binance, out _), "maxBorrowable 回空同样不写");
            Assert.IsTrue(plane.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));
        }

        /// <summary>
        /// The venue key is the instance's own <c>MarketName</c>: a Binance.US account's borrowable
        /// amount filed under <c>binance</c> would size orders on the other exchange.
        /// </summary>
        [Test]
        public void CrossMarginUsesTheInstanceMarketName()
        {
            var brokerage = TradingInstance(new BinanceUSBrokerage());
            AddCryptoPair(brokerage, Market.BinanceUS, "BTC", "USDT", 60000m);

            brokerage.WriteCrossMarginMargin(
                MarginAccount(true, Margin("USDT", 8000m, 0m, 0m, 8000m)),
                Borrowable(("USDT", 5000m), ("BTC", 0.04m)),
                Prices(("USDT", 1m), ("BTC", 60000m)),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.BinanceUS, out _));
            Assert.IsFalse(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _),
                "BinanceUS 的可用保证金不许填到 binance 的槽位里");
        }

        /// <summary>
        /// A cross-margin account routinely holds a coin this strategy never subscribed to — a BNB
        /// fee balance, residue from a pair that was dropped. Nothing in <c>Securities</c> can price
        /// it, so with the subscribed price as the only source that one row blocks EVERY margin write
        /// for the rest of the run, silently. The public ticker is the second link in the chain; the
        /// write-nothing policy stays for the case where even that has no price.
        /// </summary>
        [Test]
        public void CrossMarginPricesHeldButUnsubscribedAssetFromTheTicker()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);

            // BNB is held but has no subscribed security: only the ticker can price it.
            var account = MarginAccount(true,
                Margin("USDT", 8000m, 0m, 0m, 8000m),
                Margin("BTC", 0.05m, 0m, 0.02m, 0.05m),
                Margin("BNB", 2m, 0m, 0m, 2m));
            var borrowable = Borrowable(("USDT", 5000m), ("BTC", 0.04m));

            brokerage.WriteCrossMarginMargin(
                account,
                borrowable,
                asset => brokerage.PriceInQuote(asset, "USDT", _ => null),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var withoutTicker));
            Assert.AreEqual(11000m, withoutTicker.TotalEquity,
                "行情也问不到时，不在交易的 BNB 只是被剔除（少算），不该把整个槽位卡死");

            brokerage.WriteCrossMarginMargin(
                account,
                borrowable,
                asset => brokerage.PriceInQuote(asset, "USDT", symbol => symbol == "BNBUSDT"
                    ? new Messages.PriceTicker { Symbol = symbol, Price = 500m }
                    : null),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(12000m, margin.TotalEquity,
                "公开行情把没订阅的 BNB 补上了，它就该进权益：8000 + 0.05 * 60000 + 2 * 500");
            Assert.AreEqual(5400m, margin.AvailableMargin,
                "BNB 不在交易对里，只进权益换算，不进可用额取小的集合");
        }

        /// <summary>
        /// Dust nobody can price must not take the slot down with it. A cross-margin account collects
        /// rows with no market against the quote currency — delisted tokens, airdrops, LD*/BETH-style
        /// entries — and treating those like a traded leg would silently block every margin write for
        /// the rest of the run. They are dropped from equity instead: understating equity is the
        /// conservative direction, and the price chain still names each one once per run.
        /// </summary>
        [Test]
        public void CrossMarginUntradedDustThatCannotBePricedIsExcludedInsteadOfBlocking()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);

            brokerage.WriteCrossMarginMargin(
                MarginAccount(true,
                    Margin("USDT", 8000m, 0m, 0m, 8000m),
                    Margin("BTC", 0.05m, 0m, 0.02m, 0.05m),
                    Margin("LDBTC", 0.001m, 0m, 0m, 0.001m)),
                Borrowable(("USDT", 5000m), ("BTC", 0.04m)),
                asset => brokerage.PriceInQuote(asset, "USDT", _ => null),
                "USDT");

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin),
                "一行没人能定价的灰尘不该让整个槽位永久停摆");
            Assert.AreEqual(11000m, margin.TotalEquity,
                "LDBTC 不在交易的资产里，定不了价就从权益里剔除——少算是保守方向，卡死不是");
            Assert.AreEqual(5400m, margin.AvailableMargin);
        }

        /// <summary>
        /// The other half of the same rule: a TRADED asset that cannot be priced still blocks the
        /// write. Its balance is part of what the strategy is actually working with, so dropping it
        /// would hand the reader a capacity and an equity short by a whole leg.
        /// </summary>
        [Test]
        public void CrossMarginUnpricedTradedAssetStillBlocksTheWrite()
        {
            var brokerage = TradingInstance();
            // Subscribed but priceless: no market price yet and the ticker has nothing either.
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 0m);

            brokerage.WriteCrossMarginMargin(
                MarginAccount(true,
                    Margin("USDT", 8000m, 0m, 0m, 8000m),
                    Margin("BTC", 0.05m, 0m, 0.02m, 0.05m)),
                Borrowable(("USDT", 5000m), ("BTC", 0.04m)),
                asset => brokerage.PriceInQuote(asset, "USDT", _ => null),
                "USDT");

            Assert.IsFalse(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _),
                "在交易的币定不了价，可用额和权益都会少一整条腿——这种时候必须不写");
        }

        /// <summary>
        /// The chain in order: subscribed price first, ticker only when that is missing or zero, and
        /// the quote currency itself never asks anyone.
        /// </summary>
        [Test]
        public void CrossMarginPriceChainPrefersTheSubscribedSecurity()
        {
            var brokerage = TradingInstance();
            AddCryptoPair(brokerage, Market.Binance, "BTC", "USDT", 60000m);
            AddCryptoPair(brokerage, Market.Binance, "ETH", "USDT", 0m);

            Assert.AreEqual(1m, brokerage.PriceInQuote("USDT", "USDT", _ => throw new Exception("must not be asked")),
                "quote 自己就是 1，不该为它打一次行情");
            Assert.AreEqual(60000m, brokerage.PriceInQuote("BTC", "USDT", _ => throw new Exception("must not be asked")),
                "订阅证券有价就用它——行情是回落，不是首选");
            Assert.AreEqual(3000m, brokerage.PriceInQuote("ETH", "USDT",
                symbol => new Messages.PriceTicker { Symbol = symbol, Price = 3000m }),
                "订阅了但还没有价（刚启动、没收到行情）同样要回落，否则第一轮扫描必然写不出 margin");
            Assert.AreEqual(0m, brokerage.PriceInQuote("BNB", "USDT", _ => throw new Exception("ticker down")),
                "行情端点自己炸了也只是「没有价」，不能把整轮扫描掀了");
        }

        /// <summary>
        /// The converter used to keep only <c>userAssets</c> and drop the account-level fields the
        /// margin slot is made of. Real payload casing is inconsistent (<c>TotalCollateralValueInUSDT</c>
        /// and <c>CollateralMarginLevel</c> are capitalised, the rest are not), which is why the
        /// converter matches names case-insensitively — this fixture is the documented shape.
        /// </summary>
        [Test]
        public void MarginAccountConverterReadsAccountLevelFields()
        {
            const string payload = @"{
                ""borrowEnabled"": true,
                ""marginLevel"": ""11.64405625"",
                ""CollateralMarginLevel"": ""5.4184"",
                ""totalAssetOfBtc"": ""6.82728457"",
                ""totalLiabilityOfBtc"": ""0.58633215"",
                ""totalNetAssetOfBtc"": ""6.24095242"",
                ""TotalCollateralValueInUSDT"": ""5.82728457"",
                ""transferEnabled"": true,
                ""accountType"": ""MARGIN_1"",
                ""userAssets"": [
                    {""asset"": ""BTC"", ""borrowed"": ""0.00000000"", ""free"": ""0.00499500"", ""interest"": ""0.00000000"", ""locked"": ""0.00000000"", ""netAsset"": ""0.00499500""}
                ]
            }";

            var account = JsonConvert.DeserializeObject<Messages.AccountInformation>(
                payload, new Converters.MarginAccountConverter());

            Assert.IsTrue(account.BorrowEnabled);
            Assert.AreEqual(11.64405625m, account.MarginLevel);
            Assert.AreEqual(5.4184m, account.CollateralMarginLevel);
            Assert.AreEqual(5.82728457m, account.TotalCollateralValueInUSDT);
            Assert.AreEqual(6.24095242m, account.TotalNetAssetOfBtc);
            Assert.AreEqual(0.58633215m, account.TotalLiabilityOfBtc);
            Assert.AreEqual("MARGIN_1", account.AccountType);
            Assert.AreEqual(1, account.Balances.Length, "账户级字段不能把 userAssets 挤掉");
            Assert.AreEqual(0.004995m, ((Messages.MarginBalance)account.Balances[0]).NetAsset);
        }
    }
}
