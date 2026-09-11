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
using NUnit.Framework;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Orders.Ledger;
using QuantConnect.Securities;
using QuantConnect.Tests.Common.Securities;
using QuantConnect.Util;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Unit tests for the OrderLedger wiring inside <see cref="BinanceBrokerage"/> -
    /// BuildClientOrderId, RecordAckOrAlarm/RecordClosedOrAlarm, GetLeanOrder's ledger-first
    /// resolution, and the write-terminal-state gate <see cref="BinanceBaseRestApiClient.IsConfirmedRejection"/>.
    /// These exercise the production code directly, no network - unlike
    /// OrderLedgerIntegrationTests.cs, which only covers OrderKeyConstraint/OrderKeyGenerator.
    /// </summary>
    [TestFixture]
    public class BinanceOrderLedgerWiringTests
    {
        private static Symbol SpotSymbol => Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
        private static Symbol FuturesSymbol => Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);

        private static readonly RateGate NoOpRateGate = new RateGate(1000, TimeSpan.FromSeconds(1));

        /// <summary>Order.Id has an internal setter (this assembly isn't Common).</summary>
        private static T WithId<T>(T order, int id) where T : Order
        {
            typeof(Order).GetProperty("Id").SetValue(order, id);
            return order;
        }

        private static void SetAlgorithm(BinanceBrokerage brokerage, IAlgorithm algorithm) =>
            typeof(BinanceBrokerage)
                .GetField("_algorithm", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, algorithm);

        /// <summary>
        /// Wires a real (but never-network-touching) REST client into the lazy field
        /// <see cref="BinanceBrokerage.ApiClient"/> reads - BuildClientOrderId consults
        /// ApiClient.SupportsClientOrderId(order.Type), which differs between spot and Futures.
        /// Constructing these clients does no I/O (RestClient only stores the base URL).
        /// </summary>
        private static void SetApiClient(BinanceBrokerage brokerage, BinanceBaseRestApiClient client) =>
            typeof(BinanceBrokerage)
                .GetField("_apiClientLazy", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, new Lazy<BinanceBaseRestApiClient>(() => client));

        private static BinanceGlobalSpotRestApiClient NewSpotApiClient() =>
            new BinanceGlobalSpotRestApiClient(null, null, "key", "secret", "https://api.binance.com", NoOpRateGate);

        private static BinanceFuturesRestApiClient NewFuturesApiClient() =>
            new BinanceFuturesRestApiClient(null, null, "key", "secret", "https://fapi.binance.com", NoOpRateGate);

        private static SecurityTransactionManager NewTransactions(IOrderProcessor processor)
        {
            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.NewYork));
            var transactions = new SecurityTransactionManager(null, securities);
            transactions.SetOrderProcessor(processor);
            return transactions;
        }

        /// <summary>
        /// In-memory stand-in for IOrderLedger. Every member is implemented (no default-empty
        /// stubs) so call sites that depend on state changes (RecordAck setting ExchangeOrderId)
        /// behave like the real ledger.
        /// </summary>
        private class FakeOrderLedger : IOrderLedger
        {
            private readonly Dictionary<string, LedgerEntry> _byKey = new();
            private int _seq;

            public List<(string ClientOrderId, string ExchangeOrderId)> RecordAckCalls { get; } = new();
            public List<string> RecordClosedCalls { get; } = new();
            public List<(string ClientOrderId, string Reason)> RecordDeadCalls { get; } = new();
            public bool RecordAckReturns { get; set; } = true;

            /// <summary>
            /// This run's id. Deliberately NOT a constant empty string: production code is
            /// required to compare <see cref="LedgerEntry.RunId"/> against this before trusting
            /// <see cref="LedgerEntry.LeanOrderId"/>, and an empty/null RunId here would make a
            /// stale entry (whose RunId is also empty by default) compare equal — the guard under
            /// test would look correct while proving nothing.
            /// </summary>
            public string RunId { get; set; } = "run-fake-current";

            public string Directory { get; } = "fake-ledger-dir";

            public string RegisterIntent(Order order, string venue, OrderKeyConstraint constraint)
            {
                var key = "FAKE" + (++_seq).ToString("D10");
                _byKey[key] = new LedgerEntry
                {
                    Seq = _seq,
                    Venue = venue,
                    ClientOrderId = key,
                    LeanOrderId = order.Id,
                    // RunId travels with LeanOrderId — RegisterIntent and Rebind are the only two
                    // things that write either, exactly as the real OrderLedger does.
                    RunId = this.RunId,
                    Symbol = order.Symbol?.Value,
                    Quantity = order.Quantity,
                    State = LedgerEntryState.Intent,
                    TimeUtc = DateTime.UtcNow
                };
                return key;
            }

            public bool RecordAck(string clientOrderId, string exchangeOrderId)
            {
                RecordAckCalls.Add((clientOrderId, exchangeOrderId));
                if (!RecordAckReturns)
                {
                    return false;
                }
                if (!_byKey.TryGetValue(clientOrderId, out var entry))
                {
                    return false;
                }
                entry.ExchangeOrderId = exchangeOrderId;
                entry.State = LedgerEntryState.Acked;
                return true;
            }

            public bool RecordClosed(string clientOrderId)
            {
                RecordClosedCalls.Add(clientOrderId);
                if (!_byKey.TryGetValue(clientOrderId, out var entry))
                {
                    return false;
                }
                entry.State = LedgerEntryState.Closed;
                return true;
            }

            public bool RecordDead(string clientOrderId, string reason)
            {
                RecordDeadCalls.Add((clientOrderId, reason));
                if (!_byKey.TryGetValue(clientOrderId, out var entry))
                {
                    return false;
                }
                entry.State = LedgerEntryState.Dead;
                return true;
            }

            public bool TryResolve(string venue, string exchangeOrderId, string clientOrderId, out LedgerEntry entry)
            {
                entry = null;
                if (!string.IsNullOrEmpty(clientOrderId) && _byKey.TryGetValue(clientOrderId, out var byKey))
                {
                    entry = byKey;
                }
                else if (!string.IsNullOrEmpty(exchangeOrderId))
                {
                    entry = _byKey.Values.FirstOrDefault(e => e.ExchangeOrderId == exchangeOrderId);
                }

                if (entry != null && !string.IsNullOrEmpty(venue) && entry.Venue != venue)
                {
                    entry = null;
                }

                // The real OrderLedger.TryResolve hands back a snapshot (Clone), not the live
                // object - callers are entitled to assume it won't change out from under them
                // between calls. Returning the live reference here would let a bug that depends
                // on that invariant (mutating the object in place and expecting the caller not to
                // notice) pass silently.
                entry = Clone(entry);
                return entry != null;
            }

            private static LedgerEntry Clone(LedgerEntry e) => e == null ? null : new LedgerEntry
            {
                Seq = e.Seq,
                Venue = e.Venue,
                ClientOrderId = e.ClientOrderId,
                LeanOrderId = e.LeanOrderId,
                RunId = e.RunId,
                Symbol = e.Symbol,
                Quantity = e.Quantity,
                StrategyTag = e.StrategyTag,
                ExchangeOrderId = e.ExchangeOrderId,
                State = e.State,
                TimeUtc = e.TimeUtc
            };

            public IReadOnlyList<LedgerEntry> OpenIntents =>
                _byKey.Values.Where(e => e.State == LedgerEntryState.Intent).ToList();

            public bool Rebind(string clientOrderId, int newLeanOrderId)
            {
                if (!_byKey.TryGetValue(clientOrderId, out var entry))
                {
                    return false;
                }
                entry.LeanOrderId = newLeanOrderId;
                entry.RunId = RunId;
                return true;
            }

            /// <summary>
            /// Test seam: directly seed an entry, bypassing RegisterIntent's key generation.
            /// A seeded entry with no RunId gets THIS run's — a real entry always carries the run
            /// that wrote its LeanOrderId, and leaving it null would hand every test the
            /// previous-run shape by accident. A test that wants a stale entry sets RunId itself.
            /// </summary>
            public void Seed(LedgerEntry entry)
            {
                entry.RunId ??= RunId;
                _byKey[entry.ClientOrderId] = entry;
            }

            public void Compact(DateTime beforeUtc) { }
            public void SyncToDisk() { }
            public void Dispose() { }
        }

        // ------------------------------------------------------------------
        // BuildClientOrderId
        // ------------------------------------------------------------------

        [Test]
        public void BuildClientOrderId_WithLedger_DelegatesToRegisterIntent()
        {
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, NewSpotApiClient());
            var ledger = new FakeOrderLedger();
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 7);

            var clOrdId = brokerage.BuildClientOrderId(order);

            Assert.IsTrue(clOrdId.StartsWith("FAKE"), "the ledger's key should come back unchanged");
            Assert.AreEqual(1, ledger.OpenIntents.Count);
        }

        [Test]
        public void BuildClientOrderId_WithoutLedger_ReturnsNull()
        {
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, NewSpotApiClient());
            // Not an AIAlgorithm -> Ledger resolves to null.
            var algorithm = new Mock<IAlgorithm>();
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 42);

            Assert.IsNull(brokerage.BuildClientOrderId(order),
                "no ledger wired means no newClientOrderId is sent at all - Binance previously sent none, " +
                "so this is a safe (if unimproved) fallback, not a new failure mode");
            // Second call exercises the one-time-warning branch without throwing.
            Assert.IsNull(brokerage.BuildClientOrderId(order));
        }

        [Test]
        public void BuildClientOrderId_FuturesAlgoOrderType_SkipsLedgerEvenWhenWired()
        {
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, NewFuturesApiClient());
            var ledger = new FakeOrderLedger();
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new StopMarketOrder(FuturesSymbol, 1m, 100m, DateTime.UtcNow), 8);

            var clOrdId = brokerage.BuildClientOrderId(order);

            Assert.IsNull(clOrdId, "Futures StopMarket routes through the /algo endpoint, which keys on " +
                "clientAlgoId, not newClientOrderId - registering an intent here would leave a ledger " +
                "entry that can never be acked (the /algo response never carries this key).");
            Assert.IsEmpty(ledger.OpenIntents, "must not consume a ledger key for a clientOrderId that is never sent");
        }

        [Test]
        public void BuildClientOrderId_CoinFuturesAlgoOrderType_StillRegistersIntent()
        {
            // Unlike BinanceFuturesRestApiClient, Coin-M never routes through /algo (every order
            // type goes through the standard endpoint - see BinanceCoinFuturesRestApiClient's
            // CreateOrderBody/ResolveOrderEndpoint overrides), so it must accept a client id here.
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, new BinanceCoinFuturesRestApiClient(null, null, "key", "secret", "https://dapi.binance.com", NoOpRateGate));
            var ledger = new FakeOrderLedger();
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new StopMarketOrder(FuturesSymbol, 1m, 100m, DateTime.UtcNow), 9);

            var clOrdId = brokerage.BuildClientOrderId(order);

            Assert.IsNotNull(clOrdId);
            Assert.AreEqual(1, ledger.OpenIntents.Count);
        }

        // ------------------------------------------------------------------
        // ApplyClientOrderId — the OUTBOUND half of the key contract. Everything above proves the
        // key gets MINTED; nothing proved it goes out under the name Binance expects. Doc:
        // docs/api/spot/rest-api.md:2153 — "newClientOrderId | STRING | NO | A unique id among
        // open orders."
        // ------------------------------------------------------------------

        [Test]
        public void ApplyClientOrderId_WritesTheKeyUnderNewClientOrderId()
        {
            var body = new Dictionary<string, object> { { "symbol", "BTCUSDT" } };

            NewSpotApiClient().ApplyClientOrderId(body, OrderType.Limit, "712345678901234567");

            Assert.IsTrue(body.ContainsKey("newClientOrderId"),
                $"the key must go out as newClientOrderId; body had: {string.Join(",", body.Keys)}");
            Assert.AreEqual("712345678901234567", body["newClientOrderId"]);
        }

        [Test]
        public void ApplyClientOrderId_NoKey_LeavesTheBodyUntouched()
        {
            var body = new Dictionary<string, object> { { "symbol", "BTCUSDT" } };

            NewSpotApiClient().ApplyClientOrderId(body, OrderType.Limit, null);

            Assert.AreEqual(1, body.Count, "no ledger key wired means the parameter is absent, not empty");
        }

        /// <summary>
        /// Futures conditional orders route through the /algo endpoint, which keys on
        /// <c>clientAlgoId</c>. Sending newClientOrderId there is not a silent no-op — the gate has
        /// to hold on the outbound side too, not just where the key is minted.
        /// </summary>
        [Test]
        public void ApplyClientOrderId_FuturesAlgoOrderType_DoesNotSendTheKey()
        {
            var body = new Dictionary<string, object> { { "symbol", "BTCUSDT" } };

            NewFuturesApiClient().ApplyClientOrderId(body, OrderType.StopMarket, "712345678901234567");

            Assert.IsFalse(body.ContainsKey("newClientOrderId"));
        }

        [Test]
        public void BuildClientOrderId_Spot_UsesSpotConstraint()
        {
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, NewSpotApiClient());
            OrderKeyConstraint captured = null;
            var ledger = new Mock<IOrderLedger>();
            ledger.Setup(l => l.RegisterIntent(It.IsAny<Order>(), Market.Binance, It.IsAny<OrderKeyConstraint>()))
                .Callback<Order, string, OrderKeyConstraint>((_, __, c) => captured = c)
                .Returns("700000000000000001");
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger.Object);
            SetAlgorithm(brokerage, algorithm.Object);

            brokerage.BuildClientOrderId(WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 1));

            Assert.IsNotNull(captured);
            Assert.Throws<ArgumentException>(() => captured.Validate("A.B:C/d-1_2", "binance"),
                "spot's charset does not include . : / - a futures-shaped key must be rejected here");
        }

        [Test]
        public void BuildClientOrderId_CryptoFuture_UsesFuturesConstraint()
        {
            var brokerage = new BinanceBrokerage();
            SetApiClient(brokerage, NewFuturesApiClient());
            OrderKeyConstraint captured = null;
            var ledger = new Mock<IOrderLedger>();
            ledger.Setup(l => l.RegisterIntent(It.IsAny<Order>(), Market.Binance, It.IsAny<OrderKeyConstraint>()))
                .Callback<Order, string, OrderKeyConstraint>((_, __, c) => captured = c)
                .Returns("700000000000000001");
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger.Object);
            SetAlgorithm(brokerage, algorithm.Object);

            // MarketOrder is not an algo type on Futures, so BuildClientOrderId reaches RegisterIntent.
            brokerage.BuildClientOrderId(WithId(new MarketOrder(FuturesSymbol, 1m, DateTime.UtcNow), 1));

            Assert.IsNotNull(captured);
            Assert.DoesNotThrow(() => captured.Validate("A.B:C/d-1_2", "binance"),
                "futures' wider charset (adds . : /) must accept what spot's rejects");
        }

        // ------------------------------------------------------------------
        // RecordAckOrAlarm
        // ------------------------------------------------------------------

        [Test]
        public void RecordAckOrAlarm_LedgerRejectsAck_RaisesErrorMessageEvent()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger { RecordAckReturns = false };

            BrokerageMessageEvent raised = null;
            brokerage.Message += (_, e) => raised = e;

            brokerage.RecordAckOrAlarm(ledger, "someClOrdId", "exch-1", 99, nameof(BinanceBrokerage.PlaceOrder));

            Assert.AreEqual(1, ledger.RecordAckCalls.Count);
            Assert.IsNotNull(raised, "a rejected ack must surface as a BrokerageMessageEvent, not just a log line");
            Assert.AreEqual(BrokerageMessageType.Error, raised.Type);
        }

        [Test]
        public void RecordAckOrAlarm_LedgerAcceptsAck_DoesNotRaiseEvent()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry { ClientOrderId = "k1", LeanOrderId = 1, Venue = Market.Binance, State = LedgerEntryState.Intent });

            BrokerageMessageEvent raised = null;
            brokerage.Message += (_, e) => raised = e;

            brokerage.RecordAckOrAlarm(ledger, "k1", "exch-1", 1, nameof(BinanceBrokerage.PlaceOrder));

            Assert.IsNull(raised);
        }

        [Test]
        public void RecordAckOrAlarm_NullClientOrderId_NoOps()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();

            Assert.DoesNotThrow(() => brokerage.RecordAckOrAlarm(ledger, null, "exch-1", 1, nameof(BinanceBrokerage.PlaceOrder)));
            Assert.IsEmpty(ledger.RecordAckCalls,
                "no client order id means no ledger was wired for this order - must not touch the ledger at all");
        }

        [Test]
        public void RecordAckOrAlarm_EntryAlreadyAcked_SkipsWithoutCallingLedger()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();
            var entry = new LedgerEntry { ClientOrderId = "k1", LeanOrderId = 1, Venue = Market.Binance, State = LedgerEntryState.Acked };
            ledger.Seed(entry);

            brokerage.RecordAckOrAlarm(ledger, "k1", "exch-1", 1, nameof(BinanceBrokerage.OnFillOrder), entry);

            Assert.IsEmpty(ledger.RecordAckCalls, "an entry already past Intent must not be re-acked, and passing it must skip the ledger call entirely");
        }

        // ------------------------------------------------------------------
        // RecordClosedOrAlarm
        // ------------------------------------------------------------------

        [Test]
        public void RecordClosedOrAlarm_LedgerAcceptsClose_RecordsIt()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry { ClientOrderId = "k1", LeanOrderId = 1, Venue = Market.Binance, State = LedgerEntryState.Intent });

            brokerage.RecordClosedOrAlarm(ledger, "k1", 1, nameof(BinanceBrokerage.PlaceOrder));

            Assert.AreEqual(new[] { "k1" }, ledger.RecordClosedCalls);
        }

        [Test]
        public void RecordClosedOrAlarm_NullClientOrderId_NoOps()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();

            Assert.DoesNotThrow(() => brokerage.RecordClosedOrAlarm(ledger, null, 1, nameof(BinanceBrokerage.PlaceOrder)));
            Assert.IsEmpty(ledger.RecordClosedCalls);
        }

        [Test]
        public void RecordClosedOrAlarm_EntryAlreadyClosed_SkipsWithoutCallingLedger()
        {
            var brokerage = new BinanceBrokerage();
            var ledger = new FakeOrderLedger();
            var entry = new LedgerEntry { ClientOrderId = "k4", LeanOrderId = 8, Venue = Market.Binance, State = LedgerEntryState.Closed };
            ledger.Seed(entry);

            brokerage.RecordClosedOrAlarm(ledger, "k4", 8, nameof(BinanceBrokerage.OnFillOrder), entry);

            Assert.IsEmpty(ledger.RecordClosedCalls, "a duplicate terminal report for an already-Closed entry must not append another ledger line");
        }

        // ------------------------------------------------------------------
        // IsConfirmedRejection - the write-terminal-state gate.
        // BinanceBaseRestApiClient.PlaceOrder only invokes onConfirmedRejection (which the
        // brokerage wires straight to RecordClosedOrAlarm) when this returns true, so this
        // function alone determines all three write-terminal-state scenarios.
        // ------------------------------------------------------------------

        [Test]
        public void IsConfirmedRejection_GenericBalanceRejection_ReturnsTrue()
        {
            Assert.IsTrue(BinanceBaseRestApiClient.IsConfirmedRejection(
                400, -2010, "Account has insufficient balance for requested action."));
        }

        [Test]
        public void IsConfirmedRejection_OtherErrorCode_ReturnsTrue()
        {
            Assert.IsTrue(BinanceBaseRestApiClient.IsConfirmedRejection(400, -1013, "Filter failure: LOT_SIZE"));
        }

        [Test]
        public void IsConfirmedRejection_DuplicateClientOrderId_ReturnsFalse()
        {
            // -2010 is Binance's one generic order-rejection code and covers both a genuine
            // rejection AND "this clientOrderId is already in use" - the opposite of "not
            // accepted". Only the message text tells them apart. docs/api/spot/errors.md.
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, -2010, "Duplicate order sent."));
        }

        [Test]
        public void IsConfirmedRejection_DuplicateMessageMatchIsCaseInsensitive()
        {
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, -2010, "DUPLICATE ORDER SENT."));
        }

        [Test]
        public void IsConfirmedRejection_DuplicateMessageNotGatedOnMinus2010()
        {
            // docs/api/spot/errors.md:367 documents the same "duplicate" message table for
            // -1010 ERROR_MSG_RECEIVED, -2010 NEW_ORDER_REJECTED, -2011 CANCEL_REJECTED and
            // -2038 ORDER_AMEND_REJECTED - the duplicate check must not be gated on -2010 alone.
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, -1010, "Duplicate order sent."));
        }

        [Test]
        public void IsConfirmedRejection_UnparseableResponse_ReturnsFalse()
        {
            // code == null means the response body did not parse as a Binance error at all
            // (network hiccup, proxy error page, empty content) - ambiguous, must not close
            // the ledger; the next startup's OrderLedgerRecovery has to reconcile it instead.
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, null, null));
        }

        [Test]
        public void IsConfirmedRejection_CodeZero_ReturnsFalse()
        {
            // Messages.ErrorMessage.Code is a non-nullable int, so a body that parsed as JSON but
            // had no "code" field (e.g. {}, a WAF/CDN error page, a gateway's {"error":"..."})
            // surfaces here as 0 - not evidence the exchange rejected anything.
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, 0, null));
        }

        [TestCase(500)]
        [TestCase(502)]
        [TestCase(503)]
        public void IsConfirmedRejection_Http5xx_ReturnsFalse(int httpStatus)
        {
            // docs/api/spot/rest-api.md:117 - "It is important to NOT treat this as a failure
            // operation; the execution status is UNKNOWN and could have been a success."
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(httpStatus, -2010, "Account has insufficient balance for requested action."));
        }

        [Test]
        public void IsConfirmedRejection_TransportFailure_HttpStatusZero_ReturnsFalse()
        {
            // RestSharp reports a transport-layer failure (never reached Binance) as
            // StatusCode == 0, not as a thrown exception - see ExecuteRestRequestInternal.
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(0, -2010, "Account has insufficient balance for requested action."));
        }

        [TestCase(-1000)] // UNKNOWN
        [TestCase(-1001)] // DISCONNECTED
        [TestCase(-1006)] // UNEXPECTED_RESP
        [TestCase(-1007)] // TIMEOUT - "Send status unknown; execution status unknown"
        [TestCase(-1008)] // SERVER_BUSY
        [TestCase(-1016)] // SERVICE_SHUTTING_DOWN
        public void IsConfirmedRejection_ExecutionStatusUnknownCodes_ReturnFalse(int code)
        {
            Assert.IsFalse(BinanceBaseRestApiClient.IsConfirmedRejection(400, code, "some message"));
        }

        // ------------------------------------------------------------------
        // GetLeanOrder - ledger-first resolution
        // ------------------------------------------------------------------

        [Test]
        public void GetLeanOrder_LedgerResolves_CachedOrderIDsHasIt_ResolvesFromCache()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k1",
                LeanOrderId = 5,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-1"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 5);
            brokerage.CachedOrderIDs.TryAdd(5, order);

            var resolved = brokerage.GetLeanOrder("ex-1", "k1", SpotSymbol);

            Assert.AreSame(order, resolved);
        }

        /// <summary>
        /// CachedOrderIDs is only ever written by THIS process's PlaceOrder - an order collected
        /// back from the exchange at startup, or placed by a run that has since restarted, is
        /// never in it. The ledger recognizing this clOrdId/orderId means the fill DOES belong to
        /// a tracked order, so this must resolve via Transactions rather than fall through to the
        /// legacy broker-id match (or worse, be dropped as "not ours").
        /// </summary>
        [Test]
        public void GetLeanOrder_LedgerResolves_CachedOrderIDsMiss_FallsBackToTransactions()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k2",
                LeanOrderId = 11,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-2"
            });

            var processor = new FakeOrderProcessor();
            var adoptedOrder = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 11);
            processor.AddOrder(adoptedOrder);
            var transactions = NewTransactions(processor);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            // Deliberately NOT adding order 11 to brokerage.CachedOrderIDs - that's the point.

            var resolved = brokerage.GetLeanOrder("ex-2", "k2", SpotSymbol);

            Assert.IsNotNull(resolved, "the adopted order must resolve via Transactions.GetOrderById, not be dropped as stale");
            Assert.AreEqual(11, resolved.Id);
        }

        /// <summary>
        /// LEAN order numbers restart at 1 every run, so an entry left behind by a PREVIOUS run
        /// (finished at the venue during downtime, therefore never adopted and never Rebind-ed)
        /// still carries that run's LeanOrderId. Trusting it books a late report onto whichever
        /// unrelated order happens to hold that number now — and in an arbitrage system that is
        /// usually the same symbol, so the symbol guard passes too. See LedgerEntry.RunId.
        /// </summary>
        [Test]
        public void GetLeanOrder_LedgerEntryFromPreviousRun_DoesNotResolveToThisRunsOrder()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RunId = "run-B" };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStale",
                LeanOrderId = 7,
                RunId = "run-A",              // written by the PREVIOUS run
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stale"
            });

            // This run's order 7 is an unrelated order on the SAME symbol — the collision a symbol
            // guard cannot catch. It is reachable both through CachedOrderIDs and Transactions, so
            // the test fails if either lookup is left ungated.
            var thisRunsOrder7 = WithId(new MarketOrder(SpotSymbol, 99m, DateTime.UtcNow), 7);
            brokerage.CachedOrderIDs.TryAdd(7, thisRunsOrder7);
            var processor = new FakeOrderProcessor();
            processor.AddOrder(thisRunsOrder7);
            var transactions = NewTransactions(processor);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            var resolved = brokerage.GetLeanOrder("ex-stale", "kStale", SpotSymbol, out var entry);

            Assert.IsNull(resolved,
                "a previous run's LeanOrderId must not resolve to this run's order that happens to share the number");
            Assert.IsNotNull(entry,
                "the entry itself is still handed back — RecordAck is keyed on clOrdId and stays valid across runs");
        }

        /// <summary>
        /// A stale entry is not a one-shot event: an order still alive at the venue but never
        /// adopted this run produces one report per fill, and BrokerageMessageType.Warning reaches
        /// the algorithm as an Error. Dedupe per clOrdId — per-entity, never a per-process bool,
        /// so a second stale key is still reported.
        /// </summary>
        [Test]
        public void GetLeanOrder_LedgerEntryFromPreviousRun_WarnsOncePerClientOrderId()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RunId = "run-B" };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStaleRepeat",
                LeanOrderId = 7,
                RunId = "run-A",
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stale-repeat"
            });
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStaleOther",
                LeanOrderId = 8,
                RunId = "run-A",
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stale-other"
            });

            var transactions = NewTransactions(new FakeOrderProcessor());
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            var messages = new List<BrokerageMessageEvent>();
            brokerage.Message += (_, e) => messages.Add(e);

            brokerage.GetLeanOrder("ex-stale-repeat", "kStaleRepeat", SpotSymbol);
            brokerage.GetLeanOrder("ex-stale-repeat", "kStaleRepeat", SpotSymbol);

            Assert.AreEqual(1, messages.Count(m => m.Code == "StaleLedgerRunId"),
                "the same stale key must warn once per run — every report otherwise becomes an algorithm Error");

            brokerage.GetLeanOrder("ex-stale-other", "kStaleOther", SpotSymbol);

            Assert.AreEqual(2, messages.Count(m => m.Code == "StaleLedgerRunId"),
                "dedupe is per clOrdId, not a per-process bool — a second stale entry must still be reported");
        }

        [Test]
        public void GetLeanOrder_NoLedgerEntry_FallsBackToLegacyBrokerIdMatch()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger(); // empty - nothing seeded
            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 3);

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId("999")).Returns(new List<Order> { order });
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            var resolved = brokerage.GetLeanOrder("999", null, SpotSymbol);

            Assert.AreSame(order, resolved,
                "an order placed before the ledger existed has no ledger entry - must still resolve " +
                "via the pre-existing broker-id match");
        }

        [Test]
        public void GetLeanOrder_LedgerHasNoEntry_DoesNotThrow()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger(); // empty

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            Assert.DoesNotThrow(() => brokerage.GetLeanOrder(
                OrderKeyGenerator.Build(1, 1), OrderKeyGenerator.Build(1, 1), SpotSymbol));
        }

        // ------------------------------------------------------------------
        // OnNewBrokerageOrder / OnFillOrder — Task 8A: backfill RecordAck/RecordClosed
        // from inbound reports. Before this, neither inbound handler ever called RecordAck
        // or RecordClosed: a PlaceOrder REST ack lost to a timeout left the ledger entry
        // stuck on Intent forever even though the exchange's own NEW event confirmed the
        // order landed fine (OnNewBrokerageOrder's "already tracked" branch just returned),
        // and ordinary fills/cancels never closed the entry at all.
        // ------------------------------------------------------------------

        /// <summary>
        /// Builds an <see cref="Execution"/> the same way the real WS payload would deserialize
        /// into one — OrderStatus/ExecutionType have private setters guarded by [JsonProperty],
        /// so going through Newtonsoft (rather than an object initializer) is required.
        /// </summary>
        private static QuantConnect.Brokerages.Binance.Messages.Execution BuildExecution(string orderId, string clientOrderId, string orderStatus, string executionType = "TRADE")
        {
            var json = "{\"s\":\"BTCUSDT\",\"i\":\"" + orderId + "\",\"c\":\"" + clientOrderId + "\"," +
                       "\"S\":\"BUY\",\"X\":\"" + orderStatus + "\",\"x\":\"" + executionType + "\"," +
                       "\"T\":1597019583085,\"L\":50000,\"l\":1,\"n\":0.5,\"N\":\"USDT\",\"q\":1,\"p\":50000}";
            return JsonConvert.DeserializeObject<QuantConnect.Brokerages.Binance.Messages.Execution>(json);
        }

        [Test]
        public void OnNewBrokerageOrder_ExistingOrderEntryStillIntent_BackfillsRecordAckWithReportsExchangeOrderId()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k1",
                LeanOrderId = 5,
                Venue = Market.Binance,
                State = LedgerEntryState.Intent
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 5);
            brokerage.CachedOrderIDs.TryAdd(5, order);

            // NEW: PlaceOrder's REST ack was lost to a timeout, but the exchange's own NEW
            // event proves it landed and carries the exchange order id.
            brokerage.OnNewBrokerageOrder(BuildExecution("ex-9", "k1", "NEW"));

            Assert.AreEqual(new[] { ("k1", "ex-9") }, ledger.RecordAckCalls.ToArray());
        }

        [Test]
        public void OnNewBrokerageOrder_ExistingOrderEntryAlreadyAcked_DoesNotCallRecordAckAgain()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k2",
                LeanOrderId = 6,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-2"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 6);
            brokerage.CachedOrderIDs.TryAdd(6, order);

            brokerage.OnNewBrokerageOrder(BuildExecution("ex-2", "k2", "NEW"));

            Assert.IsEmpty(ledger.RecordAckCalls, "an already-Acked entry must not be re-acked");
        }

        /// <summary>
        /// 一条解析不到本地订单的回报有两种成因，处置完全相反：钥匙形状是我们的却查无 = 账本
        /// 丢了写入或存在第二个写者（停机级）；不是我们的形状 = App 手工单，正常。原来两者共用
        /// 一句 "order not found"，日志里长得一模一样。判据是 OrderKeyGenerator.IsOurs，与 OKX 侧
        /// HandleOrderUpdate 同一条。告警必须走 OnMessage —— Log 会被刷过去，而
        /// IResultHandler.BrokerageMessage 的两个实现都是 NOP。
        /// </summary>
        [Test]
        public void OnFillOrder_UnresolvedReportCarryingOurKeyShape_RaisesBrokerageMessageOncePerKey()
        {
            var ourKey = OrderKeyGenerator.Build(41, 7);
            var otherOurKey = OrderKeyGenerator.Build(42, 7);
            var brokerage = NewBrokerageWithNoResolvableOrders();

            var messages = new List<BrokerageMessageEvent>();
            brokerage.Message += (_, e) => messages.Add(e);

            brokerage.OnFillOrder(BuildExecution("ex-unknown", ourKey, "FILLED"));
            brokerage.OnFillOrder(BuildExecution("ex-unknown", ourKey, "FILLED"));

            Assert.AreEqual(1, messages.Count(m => m.Code == "UnknownOwnClientOrderId"),
                "our own key that the ledger does not know is a halt condition — it must surface as a " +
                "BrokerageMessageEvent, and exactly once per key (one such order fills repeatedly)");
            Assert.AreEqual(BrokerageMessageType.Error, messages.Single(m => m.Code == "UnknownOwnClientOrderId").Type);
            Assert.IsTrue(messages.Single(m => m.Code == "UnknownOwnClientOrderId").Message.Contains(ourKey),
                "the message must name the key so it can be grepped in orders.jsonl");

            brokerage.OnFillOrder(BuildExecution("ex-unknown-2", otherOurKey, "FILLED"));

            Assert.AreEqual(2, messages.Count(m => m.Code == "UnknownOwnClientOrderId"),
                "dedupe is per clOrdId, not a per-process bool — a second unknown key must still be reported");
        }

        /// <summary>
        /// 反向锁：不是我们形状的 clOrdId（币安 App 手工单、升级前的裸 id 单）是正常现象，
        /// 报警等于把这条告警变成噪音，几天后没人再看它。
        /// </summary>
        [TestCase("web_4f2a9c1b")]
        [TestCase("6")]
        [TestCase("")]
        public void OnFillOrder_UnresolvedReportNotOurKeyShape_DoesNotRaiseBrokerageMessage(string clientOrderId)
        {
            var brokerage = NewBrokerageWithNoResolvableOrders();

            var messages = new List<BrokerageMessageEvent>();
            brokerage.Message += (_, e) => messages.Add(e);

            brokerage.OnFillOrder(BuildExecution("ex-manual", clientOrderId, "FILLED"));

            Assert.IsEmpty(messages,
                "a manual order placed in the Binance app is not evidence of ledger corruption — alarming on it " +
                "turns the halt-level signal into noise");
        }

        /// <summary>
        /// 一个既没有账本条目、也没有任何本地订单能匹配 broker id 的 brokerage：入站回报走到
        /// "解析不到"那条分支。Transactions 必须真的接上并返回空——不接的话是 NPE 而不是被测行为。
        /// </summary>
        private static BinanceBrokerage NewBrokerageWithNoResolvableOrders()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger(); // empty — nothing seeded

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);
            return brokerage;
        }

        [Test]
        public void OnFillOrder_FillReachesTerminalState_RecordsClosed()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k3",
                LeanOrderId = 7,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-3"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 7);
            brokerage.CachedOrderIDs.TryAdd(7, order);

            brokerage.OnFillOrder(BuildExecution("ex-3", "k3", "FILLED"));

            Assert.AreEqual(new[] { "k3" }, ledger.RecordClosedCalls);
        }

        [Test]
        public void OnFillOrder_CancelReachesTerminalState_RecordsClosed()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k4",
                LeanOrderId = 8,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-4"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 8);
            brokerage.CachedOrderIDs.TryAdd(8, order);

            brokerage.OnFillOrder(BuildExecution("ex-4", "k4", "CANCELED"));

            Assert.AreEqual(new[] { "k4" }, ledger.RecordClosedCalls);
        }

        /// <summary>
        /// 闭账凭回报，归属凭 RunId，两者解耦（spec:
        /// Lean docs/superpowers/specs/2026-08-26-ledger-close-on-late-terminal-report.md）。
        /// 上一轮的单在停机期间于场所完结，本轮收到迟到的终态回报：RunId 守卫拒绝归属、legacy
        /// broker-id 回落也解析不出订单——改动前这条路连 RecordAck 都不写就 return，条目永久
        /// 卡在原状态。"这单已在场所终结"写在回报里，按 clOrdId 闭账与归属无关，必须照写。
        /// </summary>
        [Test]
        public void OnFillOrder_EntryFromPreviousRun_TerminalReport_StillRecordsClosed()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RunId = "run-B" };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStaleFill",
                LeanOrderId = 7,
                RunId = "run-A",              // written by the PREVIOUS run
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stale-fill"
            });

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            OrderEvent raisedEvent = null;
            brokerage.OrdersStatusChanged += (_, events) => raisedEvent = events.FirstOrDefault();

            brokerage.OnFillOrder(BuildExecution("ex-stale-fill", "kStaleFill", "FILLED"));

            Assert.AreEqual(new[] { "kStaleFill" }, ledger.RecordClosedCalls,
                "a terminal report proves the order finished at the venue — the close is keyed on " +
                "clOrdId and must not depend on resolving a local order");
            Assert.IsNull(raisedEvent,
                "closing the ledger must not re-enable attribution — no fill event without a resolved order");
        }

        /// <summary>
        /// 同一条路的放大形态：条目还停在 Intent（发单 ack 当时丢了）。迟到的终态回报必须
        /// 一路写到 Closed——只推到 Acked 比留在 Intent 更糟，Acked 没有任何机制看着。
        /// </summary>
        [Test]
        public void OnFillOrder_EntryFromPreviousRunStillIntent_TerminalReport_AcksThenCloses()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RunId = "run-B" };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStaleIntentFill",
                LeanOrderId = 3,
                RunId = "run-A",
                Venue = Market.Binance,
                State = LedgerEntryState.Intent
            });

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            brokerage.OnFillOrder(BuildExecution("ex-stale-if", "kStaleIntentFill", "FILLED"));

            Assert.AreEqual(new[] { ("kStaleIntentFill", "ex-stale-if") }, ledger.RecordAckCalls.ToArray(),
                "the report proves the order reached the venue — backfill the ack even without a resolved order");
            Assert.AreEqual(new[] { "kStaleIntentFill" }, ledger.RecordClosedCalls,
                "and it proves the order FINISHED there — the close must follow");
        }

        /// <summary>反向锁：非终态的迟到回报（单子还活着）绝不能闭账。</summary>
        [Test]
        public void OnFillOrder_EntryFromPreviousRun_NonTerminalReport_DoesNotClose()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RunId = "run-B" };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStaleLive",
                LeanOrderId = 4,
                RunId = "run-A",
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stale-live"
            });

            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor.Setup(x => x.GetOrdersByBrokerageId(It.IsAny<string>())).Returns(new List<Order>());
            var transactions = NewTransactions(orderProcessor.Object);

            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            SetAlgorithm(brokerage, algorithm.Object);

            brokerage.OnFillOrder(BuildExecution("ex-stale-live", "kStaleLive", "PARTIALLY_FILLED"));

            Assert.IsEmpty(ledger.RecordClosedCalls,
                "PARTIALLY_FILLED means the order is still live at the venue — closing would let Compact " +
                "erase an entry whose order can still fill");
        }

        /// <summary>
        /// End-to-end for the STP terminal state: an order the exchange expired due to self-trade
        /// prevention must close its ledger entry just like an ordinary cancel does. Both halves of
        /// the mapping have to be right for this to pass — the execution type (TRADE_PREVENTION →
        /// Fill, otherwise OnFillOrder is never even reached) and the order status
        /// (EXPIRED_IN_MATCH → Canceled, otherwise IsClosed() is false and nothing is written).
        /// Same account on both sides of an arbitrage pair is the ordinary case, not an exotic one.
        /// </summary>
        [Test]
        public void OnFillOrder_SelfTradePreventionExpiry_RecordsClosed()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "kStp",
                LeanOrderId = 31,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-stp"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 31);
            brokerage.CachedOrderIDs.TryAdd(31, order);

            OrderEvent raised = null;
            brokerage.OrdersStatusChanged += (_, events) => raised = events.FirstOrDefault();

            brokerage.OnFillOrder(BuildExecution("ex-stp", "kStp", "EXPIRED_IN_MATCH"));

            Assert.AreEqual(new[] { "kStp" }, ledger.RecordClosedCalls,
                "an STP expiry is terminal — without this write the entry sits on Acked forever");
            Assert.IsNotNull(raised, "Lean must be told the order is gone, or it keeps treating it as live");
            Assert.AreEqual(OrderStatus.Canceled, raised.Status);
        }

        /// <summary>
        /// The most common shape of a self-cancel: PlaceOrder's REST CancelOrder call fires
        /// OnOrderEvent(Canceled) synchronously, which sets order.Status = Canceled locally
        /// BEFORE the WS CANCELED echo (this OnFillOrder call) ever arrives. The dedup guard
        /// a few lines below (order.Status == status == Canceled) exists to skip re-sending the
        /// OrderEvent for that echo, but the ledger write must not live behind it - otherwise
        /// every order the algorithm itself cancels never reaches RecordClosed and Compact never
        /// has anything to reclaim for it. This is the regression test for that ordering bug.
        /// </summary>
        [Test]
        public void OnFillOrder_SelfCancelAlreadyLocallyCanceled_StillRecordsClosed()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger();
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k4",
                LeanOrderId = 8,
                Venue = Market.Binance,
                State = LedgerEntryState.Acked,
                ExchangeOrderId = "ex-4"
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            // Order is ALREADY Canceled locally - this is what PlaceOrder's synchronous REST
            // cancel path leaves behind before the WS echo below is processed.
            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 8);
            order.Status = OrderStatus.Canceled;
            brokerage.CachedOrderIDs.TryAdd(8, order);

            brokerage.OnFillOrder(BuildExecution("ex-4", "k4", "CANCELED"));

            Assert.AreEqual(new[] { "k4" }, ledger.RecordClosedCalls,
                "a self-cancel's WS echo must still close the ledger entry even though the duplicate-OrderEvent guard returns early");
        }

        [Test]
        public void OnNewBrokerageOrder_RecordAckReturnsFalse_RaisesAlgorithmError()
        {
            var brokerage = new BinanceBrokerage { CachedOrderIDs = new ConcurrentDictionary<int, Order>() };
            var ledger = new FakeOrderLedger { RecordAckReturns = false };
            ledger.Seed(new LedgerEntry
            {
                ClientOrderId = "k5",
                LeanOrderId = 9,
                Venue = Market.Binance,
                State = LedgerEntryState.Intent
            });
            var algorithm = new Mock<AIAlgorithm>();
            algorithm.Setup(a => a.OrderLedger).Returns(ledger);
            SetAlgorithm(brokerage, algorithm.Object);

            var order = WithId(new MarketOrder(SpotSymbol, 1m, DateTime.UtcNow), 9);
            brokerage.CachedOrderIDs.TryAdd(9, order);

            brokerage.OnNewBrokerageOrder(BuildExecution("ex-5", "k5", "NEW"));

            algorithm.Verify(a => a.Error(It.IsAny<string>()), Times.Once,
                "a rejected backfill ack must surface via IAlgorithm.Error, not IResultHandler.BrokerageMessage (a NOP in both result handlers)");
        }
    }
}
