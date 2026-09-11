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
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Enums;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Orders.Ledger;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// The one thing that makes reconciliation able to tell "already booked" from "missing":
    /// <see cref="OrderEvent.ExecutionId"/>. <c>ReconcilableBrokerageTransactionHandler.IsInLocalOrderEvents</c>
    /// dedupes purely by string equality against the ids on the events already booked, so the
    /// websocket path and the REST account-trade-list path must spell the SAME fill the SAME way.
    ///
    /// They did not: the websocket handler built its OrderEvent without an ExecutionId at all, so
    /// every fill the websocket had already booked looked "missing" to the reconciler a minute
    /// later and was replayed - the engine's position for a live 0.00016 BTC fill became 0.00032.
    ///
    /// FIXTURE DISCIPLINE: the expected value in these tests is never a string this file builds.
    /// It is always <see cref="AccountTrade.ExecutionId"/> read off a real REST payload, because a
    /// test that hand-assembles both sides proves only that the test agrees with itself.
    /// </summary>
    [TestFixture]
    public class BinanceExecutionIdTests
    {
        private static Symbol SpotSymbol => Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);

        /// <summary>A real fill as GET /api/v3/myTrades returns it. Symbol/id match the live run.</summary>
        private const string RestFillJson = @"{
            ""symbol"": ""BTCUSDT"",
            ""id"": 274607953,
            ""orderId"": 100234,
            ""price"": ""117000.00"",
            ""qty"": ""0.00016"",
            ""commission"": ""0.00000016"",
            ""commissionAsset"": ""BTC"",
            ""time"": 1499865549590,
            ""isBuyer"": true,
            ""isMaker"": false
        }";

        private static T WithId<T>(T order, int id) where T : QuantConnect.Orders.Order
        {
            typeof(QuantConnect.Orders.Order).GetProperty("Id").SetValue(order, id);
            return order;
        }

        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

        /// <summary>
        /// The websocket executionReport as Newtonsoft would build it - OrderStatus/ExecutionType
        /// have private setters, so it has to come through the deserializer, not an initializer.
        /// </summary>
        private static Execution BuildExecution(string brokerageSymbol, string tradeId,
            string orderStatus = "FILLED", string executionType = "TRADE", decimal lastQuantity = 0.00016m)
        {
            var json = "{\"s\":\"" + brokerageSymbol + "\",\"i\":\"ex-1\",\"c\":\"k1\"," +
                       "\"t\":\"" + tradeId + "\",\"S\":\"BUY\",\"X\":\"" + orderStatus + "\"," +
                       "\"x\":\"" + executionType + "\",\"T\":1597019583085,\"L\":117000," +
                       "\"l\":" + lastQuantity.ToStringInvariant() + ",\"n\":0.00000016,\"N\":\"BTC\"," +
                       "\"q\":0.00016,\"p\":117000}";
            return JsonConvert.DeserializeObject<Execution>(json);
        }

        /// <summary>
        /// A brokerage whose ledger resolves clOrdId "k1" to lean order 1, so OnFillOrder gets all
        /// the way to OnOrderEvent instead of bailing out at resolution.
        /// </summary>
        private static BinanceBrokerage NewBrokerageResolving(string clientOrderId, int leanOrderId, Symbol symbol)
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, QuantConnect.Orders.Order>() };
            var ledger = new FakeLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = clientOrderId,
                LeanOrderId = leanOrderId,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-1"
            });

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            brokerage.CachedOrderIDs.TryAdd(leanOrderId, WithId(new MarketOrder(symbol, 0.00016m, DateTime.UtcNow), leanOrderId));
            return brokerage;
        }

        private static List<OrderEvent> CaptureFill(BinanceBrokerage brokerage, Execution execution)
        {
            var events = new List<OrderEvent>();
            brokerage.OrdersStatusChanged += (_, e) => events.AddRange(e);
            brokerage.OnFillOrder(execution);
            return events;
        }

        /// <summary>
        /// THE regression: same fill, two paths, one id. The expected side is the REST message's
        /// own property, so a change to either spelling breaks this test.
        /// </summary>
        [Test]
        public void WebSocketFillCarriesTheSameExecutionIdTheAccountTradeListWouldReport()
        {
            var restFill = JsonConvert.DeserializeObject<AccountTrade>(RestFillJson);

            var brokerage = NewBrokerageResolving("k1", 1, SpotSymbol);
            var events = CaptureFill(brokerage, BuildExecution(restFill.Symbol, restFill.Id.ToStringInvariant()));

            var fill = events.Single(e => e.FillQuantity != 0);
            Assert.AreEqual(restFill.ExecutionId, fill.ExecutionId,
                "the websocket fill and the REST account trade list must spell the same fill identically, " +
                "or ReconcilableBrokerageTransactionHandler replays every fill the websocket already booked");
        }

        /// <summary>
        /// The symbol prefix is not decoration: Binance trade ids are unique per symbol only, so a
        /// bare id would make BTCUSDT trade 41 dedupe against ETHUSDT trade 41 and silently drop a
        /// genuine fill. Locks the qualifier in place - dropping it makes this fail.
        /// </summary>
        [Test]
        public void SameTradeIdOnTwoSymbolsProducesTwoDifferentExecutionIds()
        {
            var btc = NewBrokerageResolving("k1", 1, SpotSymbol);
            var eth = NewBrokerageResolving("k1", 1, Symbol.Create("ETHUSDT", SecurityType.Crypto, Market.Binance));

            var btcId = CaptureFill(btc, BuildExecution("BTCUSDT", "41")).Single(e => e.FillQuantity != 0).ExecutionId;
            var ethId = CaptureFill(eth, BuildExecution("ETHUSDT", "41")).Single(e => e.FillQuantity != 0).ExecutionId;

            Assert.AreNotEqual(btcId, ethId,
                "trade ids are per-symbol sequences - unqualified, one symbol's fill dedupes against another's");
            Assert.AreEqual("BTCUSDT-41", btcId);
        }

        /// <summary>
        /// Every partial fill is its own execution and must carry its own id, otherwise the second
        /// leg of a partially filled order dedupes against the first and never gets replayed.
        /// </summary>
        [Test]
        public void EachPartialFillCarriesItsOwnExecutionId()
        {
            var brokerage = NewBrokerageResolving("k1", 1, SpotSymbol);
            var events = new List<OrderEvent>();
            brokerage.OrdersStatusChanged += (_, e) => events.AddRange(e);

            brokerage.OnFillOrder(BuildExecution("BTCUSDT", "41", "PARTIALLY_FILLED", lastQuantity: 0.00008m));
            brokerage.OnFillOrder(BuildExecution("BTCUSDT", "42", "FILLED", lastQuantity: 0.00008m));

            var ids = events.Where(e => e.FillQuantity != 0).Select(e => e.ExecutionId).ToArray();
            Assert.AreEqual(new[] { "BTCUSDT-41", "BTCUSDT-42" }, ids);
        }

        /// <summary>
        /// A non-trade executionReport (NEW / CANCELED) carries <c>"t": -1</c>, Binance's "no trade"
        /// sentinel. Emitting "BTCUSDT--1" as an execution id would make every cancel on a symbol
        /// look like the same already-booked fill.
        /// </summary>
        [TestCase("-1")]
        [TestCase("")]
        public void NonTradeReportCarriesNoExecutionId(string tradeId)
        {
            var brokerage = NewBrokerageResolving("k1", 1, SpotSymbol);
            var events = CaptureFill(brokerage, BuildExecution("BTCUSDT", tradeId, "CANCELED", "CANCELED", 0m));

            Assert.IsTrue(events.All(e => string.IsNullOrEmpty(e.ExecutionId)),
                "an event that is not a fill has no execution to identify");
        }

        /// <summary>
        /// Futures/coin-futures send a different envelope (<c>ORDER_TRADE_UPDATE</c>, fill nested
        /// under <c>o</c>) but reach the same OnFillOrder, and their REST history is the same
        /// <see cref="AccountTrade"/> off /fapi/v1/userTrades. Both halves are exercised from their
        /// real wire payloads so "futures goes through the same code" is measured, not assumed.
        /// </summary>
        [Test]
        public void FuturesWireFormatProducesTheSameExecutionIdAsItsAccountTradeList()
        {
            // Verbatim shape of the USD-M futures user data stream fill event.
            const string futuresStream = @"{
                ""e"": ""ORDER_TRADE_UPDATE"",
                ""T"": 1568879465651,
                ""o"": {
                    ""s"": ""BTCUSDT"", ""c"": ""k1"", ""S"": ""BUY"", ""o"": ""LIMIT"",
                    ""i"": ""ex-1"", ""x"": ""TRADE"", ""X"": ""FILLED"", ""t"": ""698759"",
                    ""T"": 1568879465651, ""L"": ""117000"", ""l"": ""0.00016"",
                    ""n"": ""0.00000016"", ""N"": ""BTC"", ""q"": ""0.00016"", ""p"": ""117000""
                }
            }";
            // Verbatim from /fapi/v1/userTrades — same fill, as reconciliation would see it.
            const string futuresRestFill = @"{
                ""buyer"": true, ""commission"": ""-0.00000016"", ""commissionAsset"": ""BTC"",
                ""id"": 698759, ""orderId"": 25851813, ""price"": ""117000"", ""qty"": ""0.00016"",
                ""side"": ""BUY"", ""symbol"": ""BTCUSDT"", ""time"": 1569514978020
            }";

            Assert.IsTrue(BinanceBrokerage.TryGetExecution(JObject.Parse(futuresStream), out var execution, out var action));
            Assert.AreEqual(ExecutionAction.Fill, action);

            var brokerage = NewBrokerageResolving("k1", 1, Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance));
            var fill = CaptureFill(brokerage, execution).Single(e => e.FillQuantity != 0);

            Assert.AreEqual(JsonConvert.DeserializeObject<AccountTrade>(futuresRestFill).ExecutionId, fill.ExecutionId);
        }

        /// <summary>
        /// Minimal ledger stand-in: only resolution matters here, the write paths are covered by
        /// BinanceOrderLedgerWiringTests.
        /// </summary>
        private class FakeLedger : IOrderLedger
        {
            private readonly Dictionary<string, LedgerEntry> _byKey = new();

            public string RunId { get; set; } = "run-fake-current";

            public string Directory { get; } = "fake-ledger-dir";

            public void Seed(LedgerEntry entry)
            {
                entry.RunId ??= RunId;
                _byKey[entry.ClientOrderId] = entry;
            }

            public string RegisterIntent(QuantConnect.Orders.Order order, string venue, OrderKeyConstraint constraint) => null;

            public bool TryResolve(string venue, string exchangeOrderId, string clientOrderId, out LedgerEntry entry)
            {
                entry = null;
                if (!string.IsNullOrEmpty(clientOrderId) && _byKey.TryGetValue(clientOrderId, out entry))
                {
                    return true;
                }
                entry = _byKey.Values.FirstOrDefault(e => e.ExchangeOrderId == exchangeOrderId && e.Venue == venue);
                return entry != null;
            }

            public bool RecordAck(string clientOrderId, string exchangeOrderId) => true;

            public bool RecordClosed(string clientOrderId) => true;

            public bool RecordDead(string clientOrderId, string reason) => true;

            public bool Rebind(string clientOrderId, int newLeanOrderId) => true;

            public IReadOnlyList<LedgerEntry> OpenIntents => _byKey.Values.ToList();

            public void Compact(DateTime beforeUtc) { }

            public void SyncToDisk() { }

            public void Dispose() { }
        }
    }
}
