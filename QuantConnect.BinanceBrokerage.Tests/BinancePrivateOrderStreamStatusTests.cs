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
using System.Collections.Generic;
using System.Linq;
using System.Net;
using Moq;
using Newtonsoft.Json.Linq;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Brokerages.Composite;
using QuantConnect.Interfaces;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    [TestFixture]
    public class BinancePrivateOrderStreamStatusTests
    {
        private const string SpotDataWs = "wss://demo-stream.binance.com/ws";
        private const string SpotOrderWsApi = "wss://demo-ws-api.binance.com/ws-api/v3";
        private const string SpotRestUrl = "https://demo-api.binance.com";
        private const string FuturesWsUrl = "wss://fstream.binancefuture.com/private/ws";
        private const string FuturesRestUrl = "https://testnet.binancefuture.com";
        private const string PmWsUrl = "wss://fstream.binance.com/pm/ws";
        private const string PmRestUrl = "https://papi.binance.com";

        [SetUp]
        public void SetUp()
        {
            BrokerageDataService.Reset();
        }

        [Test]
        public void AllBinanceBrokerageFamiliesImplementIPrivateOrderStreamStatus()
        {
            using var spot = new BinanceBrokerage();
            using var futures = new BinanceFuturesBrokerage();
            using var pm = new BinancePortfolioMarginBrokerage();

            Assert.IsInstanceOf<IPrivateOrderStreamStatus>(spot);
            Assert.IsInstanceOf<IPrivateOrderStreamStatus>(futures);
            Assert.IsInstanceOf<IPrivateOrderStreamStatus>(pm);
        }

        [Test]
        public void DataQueueHandlerOnlyInstances_ReportUnverified()
        {
            var spotWs = new FakeWebSocket();
            var futuresWs = new FakeWebSocket();
            var pmWs = new FakeWebSocket();

            using var spot = new TestSpotBrokerage(spotWs, new StubGlobalSpotRestApiClient(), SpotDataWs, SpotOrderWsApi, algorithm: null);
            using var futures = new TestFuturesBrokerage(futuresWs, new StubFuturesRestApiClient("lk-1"), algorithm: null);
            using var pm = new TestPortfolioMarginBrokerage(pmWs, new StubPortfolioMarginRestApiClient("pm-lk-1"), algorithm: null);

            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, spot.OrderStreamReadiness);
            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, futures.OrderStreamReadiness);
            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, pm.OrderStreamReadiness);

            // Even if the underlying socket opens, a DQH-only instance must never claim Ready
            spotWs.RaiseOpen();
            futuresWs.RaiseOpen();
            pmWs.RaiseOpen();

            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, spot.OrderStreamReadiness);
            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, futures.OrderStreamReadiness);
            Assert.AreEqual(PrivateOrderStreamReadiness.Unverified, pm.OrderStreamReadiness);
        }

        [Test]
        public void SpotWsApi_NotReadyUntilSubscribe200Ack_DegradesOnDropAndRecoversWithHigherRevision()
        {
            var ws = new FakeWebSocket();
            var client = new StubGlobalSpotRestApiClient();
            using var brokerage = new TestSpotBrokerage(ws, client, SpotDataWs, SpotOrderWsApi, CreateAlgorithm(AccountType.Cash));
            brokerage.PrivateSubscribeAckTimeout = TimeSpan.FromMilliseconds(50);

            // Before connect: strictly NotReady
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            // Trigger lazy ApiClient + Connect -> opens WS and sends userDataStream.subscribe.signature
            ws.AutoOpenOnConnect = true;
            _ = brokerage.GetOpenOrders();

            Assert.AreEqual(1, ws.SentMessages.Count, "opening WS-API must send userDataStream.subscribe.signature");
            var firstSub = JObject.Parse(ws.SentMessages[0]);
            Assert.AreEqual("userDataStream.subscribe.signature", firstSub.Value<string>("method"));
            var firstId = firstSub.Value<string>("id");
            Assert.IsFalse(string.IsNullOrEmpty(firstId));

            // Still NotReady before 200 ACK arrives
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            StringAssert.Contains("awaiting userDataStream.subscribe.signature", brokerage.OrderStreamStatusReason);

            // Mismatched id 200 response must NOT mark Ready
            ws.RaiseTextMessage($"{{\"id\":\"wrong-id\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            // Matching id 200 ACK promotes to Ready
            ws.RaiseTextMessage($"{{\"id\":\"{firstId}\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            Assert.IsNotNull(brokerage.OrderStreamStatusUpdatedUtc);
            StringAssert.Contains("status=200", brokerage.OrderStreamStatusReason);
            var readyRevision = brokerage.OrderStreamRevision;

            // Error immediately degrades to NotReady and bumps revision
            ws.RaiseError("socket reset");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, readyRevision);
            var afterErrorRevision = brokerage.OrderStreamRevision;

            // Close immediately keeps NotReady and bumps revision again
            ws.RaiseClose("1006 abnormal");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, afterErrorRevision);
            var afterCloseRevision = brokerage.OrderStreamRevision;

            // Reconnect: WS opens -> sends new subscribe request -> NotReady until new 200 ACK
            brokerage.Connect();
            Assert.AreEqual(2, ws.SentMessages.Count);
            var secondSub = JObject.Parse(ws.SentMessages[1]);
            var secondId = secondSub.Value<string>("id");
            Assert.AreNotEqual(firstId, secondId);
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, afterCloseRevision);

            // Old id ACK must not work on the new connection
            ws.RaiseTextMessage($"{{\"id\":\"{firstId}\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            // New id 200 ACK restores Ready with a strictly higher revision
            ws.RaiseTextMessage($"{{\"id\":\"{secondId}\",\"status\":200,\"result\":{{\"subscriptionId\":1}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, afterCloseRevision);

            // Disconnect immediately degrades
            var revBeforeDisconnect = brokerage.OrderStreamRevision;
            brokerage.Disconnect();
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, revBeforeDisconnect);
        }

        [Test]
        public void SpotWsApi_SubscribeErrorAndEventStreamTerminated_FailClosedImmediately()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubGlobalSpotRestApiClient();
            using var brokerage = new TestSpotBrokerage(ws, client, SpotDataWs, SpotOrderWsApi, CreateAlgorithm(AccountType.Cash));
            brokerage.PrivateSubscribeAckTimeout = TimeSpan.FromMilliseconds(50);

            _ = brokerage.GetOpenOrders();
            var firstId = JObject.Parse(ws.SentMessages[0]).Value<string>("id");
            var revBeforeError = brokerage.OrderStreamRevision;

            // Subscribe error keeps NotReady and bumps revision
            ws.RaiseTextMessage($"{{\"id\":\"{firstId}\",\"status\":400,\"error\":{{\"code\":-1022,\"msg\":\"Signature for this request is not valid.\"}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, revBeforeError);
            StringAssert.Contains("-1022", brokerage.OrderStreamStatusReason);

            // Re-open, confirm 200 ACK -> Ready
            ws.RaiseOpen();
            var secondId = JObject.Parse(ws.SentMessages[1]).Value<string>("id");
            ws.RaiseTextMessage($"{{\"id\":\"{secondId}\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            var readyRev = brokerage.OrderStreamRevision;

            // eventStreamTerminated degrades immediately
            ws.RaiseTextMessage("{\"subscriptionId\":0,\"event\":{\"e\":\"eventStreamTerminated\",\"E\":1728973001334}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, readyRev);
        }

        [Test]
        public void CrossMarginToken_RequiresSubscribeListenToken200Ack()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubCrossMarginRestApiClient("margin-token-1");
            using var brokerage = new TestSpotBrokerage(ws, client, SpotDataWs, SpotOrderWsApi, CreateAlgorithm(AccountType.Margin));
            brokerage.PrivateSubscribeAckTimeout = TimeSpan.FromMilliseconds(50);

            _ = brokerage.GetOpenOrders();
            Assert.AreEqual(1, ws.SentMessages.Count);
            var sub = JObject.Parse(ws.SentMessages[0]);
            Assert.AreEqual("userDataStream.subscribe.listenToken", sub.Value<string>("method"));
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            ws.RaiseTextMessage($"{{\"id\":\"{sub.Value<string>("id")}\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
        }

        [Test]
        public void FuturesListenKey_RequiresValidListenKeyOnOpen_AndDegradesOnExpireCloseDisconnectDispose()
        {
            // Case 1: Empty listenKey fails closed even when WS opens
            var emptyKeyWs = new FakeWebSocket { AutoOpenOnConnect = true };
            using (var badFutures = new TestFuturesBrokerage(emptyKeyWs, new StubFuturesRestApiClient(null), CreateAlgorithm(AccountType.Margin)))
            {
                _ = badFutures.GetOpenOrders();
                Assert.IsTrue(emptyKeyWs.IsOpen);
                Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, badFutures.OrderStreamReadiness,
                    "a StandardListenKey socket opened without a valid listenKey must fail closed");
            }

            // Case 2: Valid listenKey -> Ready on Open; degrades on listenKeyExpired, Closed, Disconnect, Dispose
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubFuturesRestApiClient("futures-lk-1");
            var brokerage = new TestFuturesBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            _ = brokerage.GetOpenOrders();
            Assert.AreEqual($"{FuturesWsUrl}/futures-lk-1", ws.LastInitializedUrl);
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            Assert.IsNotNull(brokerage.OrderStreamStatusUpdatedUtc);
            var rev1 = brokerage.OrderStreamRevision;

            // listenKeyExpired immediately degrades and increments revision
            ws.RaiseTextMessage("{\"e\":\"listenKeyExpired\",\"E\":1576653824250,\"listenKey\":\"futures-lk-1\"}");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, rev1);
            var revAfterExpire = brokerage.OrderStreamRevision;

            // Close and reconnect with fresh listenKey -> recovers Ready with higher revision
            ws.RaiseClose("expired");
            client.NextListenKey = "futures-lk-2";
            brokerage.Connect();
            Assert.AreEqual($"{FuturesWsUrl}/futures-lk-2", ws.LastInitializedUrl);
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, revAfterExpire);
            var revAfterReconnect = brokerage.OrderStreamRevision;

            // Dispose immediately degrades and increments revision
            brokerage.Dispose();
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, revAfterReconnect);
        }

        [Test]
        public void PortfolioMargin_ListenKeyLifecycle_ReadyDegradeAndRecover()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubPortfolioMarginRestApiClient("pm-lk-1");
            using var brokerage = new TestPortfolioMarginBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);

            brokerage.Connect();
            Assert.AreEqual($"{PmWsUrl}/pm-lk-1", ws.LastInitializedUrl);
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            var rev1 = brokerage.OrderStreamRevision;

            ws.RaiseClose("network drop");
            Assert.AreEqual(PrivateOrderStreamReadiness.NotReady, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, rev1);
            var revAfterDrop = brokerage.OrderStreamRevision;

            client.NextListenKey = "pm-lk-2";
            brokerage.Connect();
            Assert.AreEqual($"{PmWsUrl}/pm-lk-2", ws.LastInitializedUrl);
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, brokerage.OrderStreamReadiness);
            Assert.Greater(brokerage.OrderStreamRevision, revAfterDrop);
        }

        [Test]
        public void CompositeBrokerage_HealthCheckAndRecovery_PassForSpotFuturesAndPmOnceReady()
        {
            var spotWs = new FakeWebSocket { AutoOpenOnConnect = true };
            var futuresWs = new FakeWebSocket { AutoOpenOnConnect = true };
            var spotClient = new StubGlobalSpotRestApiClient();
            var futuresClient = new StubFuturesRestApiClient("futures-lk-1");

            using var spot = new TestSpotBrokerage(spotWs, spotClient, SpotDataWs, SpotOrderWsApi, CreateAlgorithm(AccountType.Cash));
            using var futures = new TestFuturesBrokerage(futuresWs, futuresClient, CreateAlgorithm(AccountType.Margin));
            spot.PrivateSubscribeAckTimeout = TimeSpan.FromMilliseconds(20);

            // Trigger both private streams (Spot awaits 200 ACK; Futures opens Ready immediately)
            _ = spot.GetOpenOrders();
            _ = futures.GetOpenOrders();

            using var composite = new CompositeBrokerage(new Dictionary<string, IBrokerage>
            {
                ["binance-spot"] = spot,
                ["binance-futures"] = futures
            });

            var messages = new List<BrokerageMessageEvent>();
            composite.Message += (_, e) => messages.Add(e);

            // Before Spot 200 ACK: Futures becomes usable; Spot fails recovery (NotReady)
            var t0 = new DateTime(2026, 12, 12, 9, 0, 0, DateTimeKind.Utc);
            composite.CheckVenueHealth(t0);
            Assert.IsTrue(composite.IsVenueUsable("binance-futures"), "Futures with open listenKey WS must pass CompositeBrokerage health check");
            Assert.IsFalse(composite.IsVenueUsable("binance-spot"), "Spot before userDataStream.subscribe 200 ACK must stay unusable");

            // Deliver Spot 200 ACK -> next health check after backoff restores Spot
            var spotSubId = JObject.Parse(spotWs.SentMessages[0]).Value<string>("id");
            spotWs.RaiseTextMessage($"{{\"id\":\"{spotSubId}\",\"status\":200,\"result\":{{\"subscriptionId\":0}}}}");
            Assert.AreEqual(PrivateOrderStreamReadiness.Ready, spot.OrderStreamReadiness);

            composite.CheckVenueHealth(t0.AddMinutes(5));
            Assert.IsTrue(composite.IsVenueUsable("binance-spot"), "Spot must pass CompositeBrokerage recovery once subscribe 200 ACK arrives");
            Assert.IsTrue(composite.IsVenueUsable("binance-futures"));

            // Drop Futures private WS -> CompositeBrokerage immediately degrades Futures
            futuresWs.RaiseClose("peer reset");
            composite.CheckVenueHealth(t0.AddMinutes(6));
            Assert.IsFalse(composite.IsVenueUsable("binance-futures"), "Futures must degrade immediately when private WS closes");
            Assert.IsTrue(composite.IsVenueUsable("binance-spot"));

            // Portfolio Margin check in CompositeBrokerage
            var pmWs = new FakeWebSocket { AutoOpenOnConnect = true };
            using var pm = new TestPortfolioMarginBrokerage(pmWs, new StubPortfolioMarginRestApiClient("pm-lk-1"), CreateAlgorithm(AccountType.Margin));
            pm.Connect();
            using var pmComposite = new CompositeBrokerage(new Dictionary<string, IBrokerage>
            {
                [Market.Binance] = pm
            });
            pmComposite.CheckVenueHealth(t0);
            Assert.IsTrue(pmComposite.IsVenueUsable(Market.Binance), "Portfolio Margin with open listenKey WS must pass CompositeBrokerage health check");
        }

        private static IAlgorithm CreateAlgorithm(AccountType accountType)
        {
            var brokerageModel = new Mock<IBrokerageModel>();
            brokerageModel.Setup(m => m.AccountType).Returns(accountType);

            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.Utc));
            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.BrokerageModel).Returns(brokerageModel.Object);
            algorithm.Setup(a => a.Securities).Returns(securities);
            return algorithm.Object;
        }

        private sealed class FakeWebSocket : IWebSocket
        {
            public bool AutoOpenOnConnect { get; set; }
            public string LastInitializedUrl { get; private set; }
            public List<string> SentMessages { get; } = new();
            public bool IsOpen { get; private set; }

            public event EventHandler<WebSocketMessage> Message;
            public event EventHandler<WebSocketError> Error;
            public event EventHandler Open;
            public event EventHandler<WebSocketCloseData> Closed;

            public void Initialize(string url, string sessionToken = null)
            {
                LastInitializedUrl = url;
            }

            public void Send(string data)
            {
                SentMessages.Add(data);
            }

            public void Connect()
            {
                if (AutoOpenOnConnect)
                {
                    RaiseOpen();
                }
            }

            public void Close()
            {
                if (IsOpen)
                {
                    RaiseClose("closed by client");
                }
            }

            public void RaiseOpen()
            {
                IsOpen = true;
                Open?.Invoke(this, EventArgs.Empty);
            }

            public void RaiseClose(string reason)
            {
                IsOpen = false;
                Closed?.Invoke(this, new WebSocketCloseData(1000, reason, true));
            }

            public void RaiseError(string message)
            {
                Error?.Invoke(this, new WebSocketError(message, new Exception(message)));
            }

            public void RaiseTextMessage(string json)
            {
                Message?.Invoke(this, new WebSocketMessage(this, new WebSocketClientWrapper.TextMessage { Message = json }));
            }
        }

        private sealed class TestSpotBrokerage : BinanceBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestSpotBrokerage(IWebSocket ws, BinanceBaseRestApiClient apiClient, string dataWsUrl, string orderWsUrl, IAlgorithm algorithm)
                : base(Market.Binance)
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(dataWsUrl, orderWsUrl, SpotRestUrl, "test-key", "test-secret", algorithm, null, null, Market.Binance);
            }

            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestFuturesBrokerage : BinanceFuturesBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestFuturesBrokerage(IWebSocket ws, BinanceBaseRestApiClient apiClient, IAlgorithm algorithm)
                : base()
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(FuturesWsUrl, FuturesWsUrl, FuturesRestUrl, "test-key", "test-secret", algorithm, null, null, Market.Binance);
            }

            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestPortfolioMarginBrokerage : BinancePortfolioMarginBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinancePortfolioMarginRestApiClient _apiClient;

            public TestPortfolioMarginBrokerage(IWebSocket ws, BinancePortfolioMarginRestApiClient apiClient, IAlgorithm algorithm)
                : base()
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(PmWsUrl, PmWsUrl, PmRestUrl, "test-key", "test-secret", algorithm, null, null, Market.Binance);
            }

            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class StubGlobalSpotRestApiClient : BinanceGlobalSpotRestApiClient
        {
            public StubGlobalSpotRestApiClient()
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "test-key", "test-secret", SpotRestUrl, new RateGate(1000, TimeSpan.FromSeconds(1)))
            {
            }

            public override IEnumerable<OpenOrder> GetOpenOrders() => Array.Empty<OpenOrder>();
            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();
            public override List<Holding> GetAccountHoldings() => new();
        }

        private sealed class StubCrossMarginRestApiClient : BinanceCrossMarginRestApiClient
        {
            public string NextListenKey { get; set; }

            public StubCrossMarginRestApiClient(string listenKey)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "test-key", "test-secret", SpotRestUrl, new RateGate(1000, TimeSpan.FromSeconds(1)))
            {
                NextListenKey = listenKey;
            }

            public override string CreateListenKey() => NextListenKey;
            public override IEnumerable<OpenOrder> GetOpenOrders() => Array.Empty<OpenOrder>();
            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();
            public override List<Holding> GetAccountHoldings() => new();
        }

        private sealed class StubFuturesRestApiClient : BinanceFuturesRestApiClient
        {
            public string NextListenKey { get; set; }

            public StubFuturesRestApiClient(string listenKey)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "test-key", "test-secret", FuturesRestUrl, new RateGate(1000, TimeSpan.FromSeconds(1)))
            {
                NextListenKey = listenKey;
            }

            public override string CreateListenKey() => NextListenKey;
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override IEnumerable<OpenOrder> GetOpenOrders() => Array.Empty<OpenOrder>();
            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();
            public override List<Holding> GetAccountHoldings() => new();
            public override FuturesAccountInformation GetFuturesAccountInformation() => new()
            {
                Assets = new List<FutureBalance>(),
                Positions = new List<FuturePosition>()
            };
        }

        private sealed class StubPortfolioMarginRestApiClient : BinancePortfolioMarginRestApiClient
        {
            public string NextListenKey { get; set; }

            public StubPortfolioMarginRestApiClient(string listenKey)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "test-key", "test-secret", PmRestUrl, SpotRestUrl, FuturesRestUrl, new RateGate(1000, TimeSpan.FromSeconds(1)))
            {
                NextListenKey = listenKey;
            }

            public override string CreateListenKey() => NextListenKey;
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override bool IsDualSidePosition() => false;
            public override IEnumerable<OpenOrder> GetOpenOrders() => Array.Empty<OpenOrder>();
            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();
            public override List<Holding> GetAccountHoldings() => new();
        }
    }
}
