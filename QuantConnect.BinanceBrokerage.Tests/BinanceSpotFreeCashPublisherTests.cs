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
using System.Net;
using Moq;
using Newtonsoft.Json.Linq;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Util;
using RestSharp;
using Order = QuantConnect.Orders.Order;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies pure-Spot free-cash publishing into <see cref="BrokerageDataService"/> on
    /// <c>GetCashBalance()</c>, <c>SweepAccountWithMargin()</c>, and live Spot fills, while ensuring
    /// Futures, Cross Margin, and Portfolio Margin brokerages never publish Spot free cash.
    /// </summary>
    [TestFixture]
    public class BinanceSpotFreeCashPublisherTests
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
            BrokerageDataService.Instance.Clear();
        }

        [TearDown]
        public void TearDown()
        {
            BrokerageDataService.Instance.Clear();
        }

        [Test]
        public void PureSpot_GetCashBalance_PublishesFreeNotTotal_AndReturnsTotalForCashBook()
        {
            var spotClient = new StubSpotClient(new BalanceEntry[]
            {
                new SpotBalance { Asset = "USDT", Free = 4.04m, Locked = 100.00m },
                new SpotBalance { Asset = "BTC", Free = 0.25m, Locked = 0.75m }
            });

            using var brokerage = new TestSpotBrokerage(spotClient, CreateAlgorithm(AccountType.Cash));
            var cashAmounts = brokerage.GetCashBalance();

            // CashBook still receives total (Free + Locked)
            Assert.AreEqual(104.04m, cashAmounts.Single(c => c.Currency == "USDT").Amount);
            Assert.AreEqual(1.00m, cashAmounts.Single(c => c.Currency == "BTC").Amount);

            // BrokerageDataService receives ONLY Free (unlocked) Spot cash
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var freeUsdt, out var updatedUtc));
            Assert.AreEqual(4.04m, freeUsdt);
            Assert.AreNotEqual(default(DateTime), updatedUtc);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "BTC", out var freeBtc, out _));
            Assert.AreEqual(0.25m, freeBtc);
        }

        [Test]
        public void PureSpot_GetCashBalanceEmpty_StillPublishesSnapshotSoMissingCurrencyReadsZero()
        {
            var spotClient = new StubSpotClient(Array.Empty<BalanceEntry>());
            using var brokerage = new TestSpotBrokerage(spotClient, CreateAlgorithm(AccountType.Cash));

            var cashAmounts = brokerage.GetCashBalance();
            Assert.IsEmpty(cashAmounts);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var freeUsdt, out _),
                "An empty pure-Spot balance reply must still publish a snapshot so split-account sizing reads 0 instead of falling back to Futures cash");
            Assert.AreEqual(0m, freeUsdt);
        }

        [Test]
        public void PureSpot_UnderCompositeMarginAccountType_StillPublishesSpotFreeCashAndAdjustsOnFill()
        {
            // Under CompositeBrokerage (Spot + UM Futures), the outer CompositeBrokerageModel defaults
            // to AccountType.Margin while the inner Spot leg uses StandardListenKey + BinanceGlobalSpotRestApiClient.
            var spotClient = new StubSpotClient(new BalanceEntry[]
            {
                new SpotBalance { Asset = "USDT", Free = 42.50m, Locked = 100.00m }
            });
            var ordersByBrokerId = new Dictionary<string, List<Order>>();
            var algorithm = CreateAlgorithm(AccountType.Margin, ordersByBrokerId);

            // dataWsUrl == orderWsUrl -> StandardListenKey (NOT CrossMarginToken), with pure Spot REST client
            using var brokerage = new TestSpotBrokerage(spotClient, algorithm, SpotDataWs, SpotDataWs);

            var cashAmounts = brokerage.GetCashBalance();
            Assert.AreEqual(142.50m, cashAmounts.Single(c => c.Currency == "USDT").Amount);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var freeUsdt, out _),
                "Pure Spot under CompositeBrokerageModel (AccountType.Margin) must still publish SpotFreeCash");
            Assert.AreEqual(42.50m, freeUsdt);

            // Live Spot Buy fill under CompositeBrokerageModel must also adjust SpotFreeCash
            var symbol = Symbol.Create("ETHUSDT", SecurityType.Crypto, Market.Binance);
            var buyOrder = new LimitOrder(symbol, 0.01m, 2000m, DateTime.UtcNow);
            buyOrder.BrokerId.Add("7001");
            ordersByBrokerId["7001"] = new List<Order> { buyOrder };
            brokerage.CachedOrderIDs = new ConcurrentDictionary<int, Order> { [7] = buyOrder };

            brokerage.OnFillOrder(ParseExecution(@"{
                ""e"":""executionReport"",""s"":""ETHUSDT"",""S"":""BUY"",""o"":""LIMIT"",
                ""x"":""TRADE"",""X"":""FILLED"",""i"":""7001"",""l"":""0.01"",""L"":""2000"",
                ""t"":""7701"",""T"":1765700004000
            }"));

            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var afterFill, out _));
            Assert.AreEqual(42.50m - (0.01m * 2000m * 1.002m), afterFill);
        }

        [Test]
        public void PureSpot_SweepAccountWithMargin_PublishesFreeWithSingleBalanceFetch()
        {
            var spotClient = new StubSpotClient(new BalanceEntry[]
            {
                new SpotBalance { Asset = "USDT", Free = 55.50m, Locked = 200.00m }
            });

            using var brokerage = new TestSpotBrokerage(spotClient, CreateAlgorithm(AccountType.Cash));
            brokerage.SweepForTest(spotClient);

            Assert.AreEqual(1, spotClient.GetCashBalanceCallCount,
                "SweepAccountWithMargin must reuse the single GetCashBalance() reply without an extra HTTP call");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var freeUsdt, out _));
            Assert.AreEqual(55.50m, freeUsdt);
        }

        [Test]
        public void PureSpot_OnFillOrder_BuyDeducts1002_SellCredits0998()
        {
            var spotClient = new StubSpotClient(new BalanceEntry[]
            {
                new SpotBalance { Asset = "USDT", Free = 1000m, Locked = 0m }
            });

            var ordersByBrokerId = new Dictionary<string, List<Order>>();
            var algorithm = CreateAlgorithm(AccountType.Cash, ordersByBrokerId);
            using var brokerage = new TestSpotBrokerage(spotClient, algorithm);
            var emittedEvents = new List<OrderEvent>();
            brokerage.OrdersStatusChanged += (_, events) => emittedEvents.AddRange(events);
            brokerage.GetCashBalance(); // Seed snapshot: 1000 USDT free

            var symbol = Symbol.Create("ETHUSDT", SecurityType.Crypto, Market.Binance);
            var buyOrder = new LimitOrder(symbol, 0.2m, 2000m, DateTime.UtcNow);
            buyOrder.BrokerId.Add("1001");
            ordersByBrokerId["1001"] = new List<Order> { buyOrder };
            brokerage.CachedOrderIDs = new ConcurrentDictionary<int, Order> { [1] = buyOrder };

            // Partial Spot Buy fill: 0.1 ETH @ 2000 = 200 notional -> deduct 200 * 1.002 = 200.4 -> 799.6
            var buyFill = ParseExecution(@"{
                ""e"":""executionReport"",
                ""s"":""ETHUSDT"",
                ""S"":""BUY"",
                ""o"":""LIMIT"",
                ""x"":""TRADE"",
                ""X"":""PARTIALLY_FILLED"",
                ""i"":""1001"",
                ""l"":""0.1"",
                ""L"":""2000"",
                ""t"":""5001"",
                ""T"":1765700000000
            }");
            brokerage.OnFillOrder(buyFill);

            Assert.AreEqual(1, emittedEvents.Count);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var afterBuy, out _));
            Assert.AreEqual(1000m - (0.1m * 2000m * 1.002m), afterBuy);

            // Spot Sell fill: 0.05 ETH @ 2000 = 100 notional -> credit 100 * 0.998 = 99.8 -> 899.4
            var sellOrder = new LimitOrder(symbol, -0.05m, 2000m, DateTime.UtcNow);
            sellOrder.BrokerId.Add("1002");
            ordersByBrokerId["1002"] = new List<Order> { sellOrder };
            brokerage.CachedOrderIDs[2] = sellOrder;

            var sellFill = ParseExecution(@"{
                ""e"":""executionReport"",
                ""s"":""ETHUSDT"",
                ""S"":""SELL"",
                ""o"":""LIMIT"",
                ""x"":""TRADE"",
                ""X"":""FILLED"",
                ""i"":""1002"",
                ""l"":""0.05"",
                ""L"":""2000"",
                ""t"":""5002"",
                ""T"":1765700001000
            }");
            brokerage.OnFillOrder(sellFill);

            Assert.AreEqual(2, emittedEvents.Count);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var afterSell, out _));
            Assert.AreEqual(afterBuy + (0.05m * 2000m * 0.998m), afterSell);

            // Canceled event (zero fill) must NOT alter Spot free cash
            var cancelOrder = new LimitOrder(symbol, 0.1m, 1900m, DateTime.UtcNow);
            cancelOrder.BrokerId.Add("1003");
            ordersByBrokerId["1003"] = new List<Order> { cancelOrder };
            brokerage.CachedOrderIDs[3] = cancelOrder;

            var cancelExec = ParseExecution(@"{
                ""e"":""executionReport"",
                ""s"":""ETHUSDT"",
                ""S"":""BUY"",
                ""o"":""LIMIT"",
                ""x"":""CANCELED"",
                ""X"":""CANCELED"",
                ""i"":""1003"",
                ""l"":""0"",
                ""L"":""0"",
                ""t"":""-1"",
                ""T"":1765700002000
            }");
            brokerage.OnFillOrder(cancelExec);

            Assert.AreEqual(3, emittedEvents.Count);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var afterCancel, out _));
            Assert.AreEqual(afterSell, afterCancel);
        }

        [Test]
        public void Futures_CrossMargin_AndPortfolioMargin_NeverPublishSpotFreeCash()
        {
            // 1. UM Futures brokerage
            var futuresClient = new StubFuturesClient(new BalanceEntry[]
            {
                new FutureBalance { Asset = "USDT", WalletBalance = 6213.73m, AvailableBalance = 5000m }
            });
            using var futures = new TestFuturesBrokerage(futuresClient, CreateAlgorithm(AccountType.Margin));
            _ = futures.GetCashBalance();
            futures.SweepForTest(futuresClient);

            Assert.IsFalse(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out _, out _),
                "BinanceFuturesBrokerage must never publish SpotFreeCash");

            // 2. Cross Margin brokerage (AccountType.Margin + BinanceCrossMarginRestApiClient)
            var cmOrdersByBrokerId = new Dictionary<string, List<Order>>();
            var crossMarginClient = new StubCrossMarginClient(new BalanceEntry[]
            {
                new MarginBalance { Asset = "USDT", Free = 500m, Locked = 100m, NetAsset = 600m }
            });
            using var crossMargin = new TestSpotBrokerage(crossMarginClient, CreateAlgorithm(AccountType.Margin, cmOrdersByBrokerId));
            var cmEvents = new List<OrderEvent>();
            crossMargin.OrdersStatusChanged += (_, events) => cmEvents.AddRange(events);
            _ = crossMargin.GetCashBalance();
            crossMargin.SweepForTest(crossMarginClient);

            Assert.IsFalse(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out _, out _),
                "Cross Margin brokerage must never publish SpotFreeCash");

            // 3. Portfolio Margin brokerage
            var pmOrdersByBrokerId = new Dictionary<string, List<Order>>();
            var pmClient = new StubPmClient();
            using var pm = new TestPmBrokerage(pmClient, CreateAlgorithm(AccountType.Margin, pmOrdersByBrokerId));
            var pmEvents = new List<OrderEvent>();
            pm.OrdersStatusChanged += (_, events) => pmEvents.AddRange(events);
            _ = pm.GetCashBalance();
            pm.SweepForTest(pmClient);

            Assert.IsFalse(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out _, out _),
                "BinancePortfolioMarginBrokerage must never publish SpotFreeCash");

            // 4. Even when a Spot snapshot exists, Cross Margin & PM fills must NEVER mutate it
            BrokerageDataService.Instance.UpdateSpotFreeCash(Market.Binance, new Dictionary<string, decimal> { ["USDT"] = 100m });

            var symbol = Symbol.Create("ETHUSDT", SecurityType.Crypto, Market.Binance);
            var cmOrder = new LimitOrder(symbol, 0.1m, 2000m, DateTime.UtcNow);
            cmOrder.BrokerId.Add("8001");
            cmOrdersByBrokerId["8001"] = new List<Order> { cmOrder };
            crossMargin.CachedOrderIDs = new ConcurrentDictionary<int, Order> { [9] = cmOrder };
            crossMargin.OnFillOrder(ParseExecution(@"{
                ""e"":""executionReport"",""s"":""ETHUSDT"",""S"":""BUY"",""o"":""LIMIT"",
                ""x"":""TRADE"",""X"":""FILLED"",""i"":""8001"",""l"":""0.1"",""L"":""2000"",
                ""t"":""8801"",""T"":1765700002500
            }"));

            var pmOrder = new LimitOrder(symbol, 0.1m, 2000m, DateTime.UtcNow);
            pmOrder.BrokerId.Add("9001");
            pmOrdersByBrokerId["9001"] = new List<Order> { pmOrder };
            pm.CachedOrderIDs = new ConcurrentDictionary<int, Order> { [10] = pmOrder };
            pm.OnFillOrder(ParseExecution(@"{
                ""e"":""executionReport"",""s"":""ETHUSDT"",""S"":""BUY"",""o"":""LIMIT"",
                ""x"":""TRADE"",""X"":""FILLED"",""i"":""9001"",""l"":""0.1"",""L"":""2000"",
                ""t"":""9901"",""T"":1765700003000
            }"));

            Assert.AreEqual(1, cmEvents.Count, "Cross Margin fill event should have been processed");
            Assert.AreEqual(1, pmEvents.Count, "PM fill event should have been processed");
            Assert.IsTrue(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out var unchanged, out _));
            Assert.AreEqual(100m, unchanged, "Cross Margin and Portfolio Margin fills must not adjust SpotFreeCash");
        }

        private static Execution ParseExecution(string json)
        {
            Assert.IsTrue(BinanceBrokerage.TryGetExecution(JObject.Parse(json), out var execution, out _));
            return execution;
        }

        private static IAlgorithm CreateAlgorithm(AccountType accountType, Dictionary<string, List<Order>> ordersByBrokerId = null)
        {
            var brokerageModel = new Mock<IBrokerageModel>();
            brokerageModel.Setup(m => m.AccountType).Returns(accountType);

            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.Utc));
            var transactions = new SecurityTransactionManager(null, securities);
            var orderProcessor = new Mock<IOrderProcessor>();
            orderProcessor
                .Setup(p => p.GetOrdersByBrokerageId(It.IsAny<string>()))
                .Returns((string brokerId) =>
                    ordersByBrokerId != null && ordersByBrokerId.TryGetValue(brokerId, out var list)
                        ? list
                        : new List<Order>());
            transactions.SetOrderProcessor(orderProcessor.Object);

            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.BrokerageModel).Returns(brokerageModel.Object);
            algorithm.Setup(a => a.Securities).Returns(securities);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            return algorithm.Object;
        }

        private sealed class TestSpotBrokerage : BinanceBrokerage
        {
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestSpotBrokerage(BinanceBaseRestApiClient apiClient, IAlgorithm algorithm,
                string dataWsUrl = SpotDataWs, string orderWsUrl = SpotOrderWsApi)
                : base(Market.Binance)
            {
                _apiClient = apiClient;
                PrivateSubscribeAckTimeout = TimeSpan.FromMilliseconds(10);
                Initialize(dataWsUrl, orderWsUrl, SpotRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            public void SweepForTest(BinanceBaseRestApiClient apiClient) => SweepAccountWithMargin(apiClient);
            protected override IWebSocket CreateWebSocket() => new NoOpWebSocket();
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestFuturesBrokerage : BinanceFuturesBrokerage
        {
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestFuturesBrokerage(BinanceBaseRestApiClient apiClient, IAlgorithm algorithm)
                : base()
            {
                _apiClient = apiClient;
                Initialize(FuturesWsUrl, FuturesWsUrl, FuturesRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            public void SweepForTest(BinanceBaseRestApiClient apiClient) => SweepAccountWithMargin(apiClient);
            protected override IWebSocket CreateWebSocket() => new NoOpWebSocket();
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestPmBrokerage : BinancePortfolioMarginBrokerage
        {
            private readonly BinancePortfolioMarginRestApiClient _apiClient;

            public TestPmBrokerage(BinancePortfolioMarginRestApiClient apiClient, IAlgorithm algorithm)
                : base()
            {
                _apiClient = apiClient;
                Initialize(PmWsUrl, PmWsUrl, PmRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            public void SweepForTest(BinanceBaseRestApiClient apiClient) => SweepAccountWithMargin(apiClient);
            protected override IWebSocket CreateWebSocket() => new NoOpWebSocket();
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class StubSpotClient : BinanceGlobalSpotRestApiClient
        {
            private readonly BalanceEntry[] _balances;
            public int GetCashBalanceCallCount { get; private set; }

            public StubSpotClient(BalanceEntry[] balances)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", SpotRestUrl, null)
            {
                _balances = balances;
            }

            public override BalanceEntry[] GetCashBalance()
            {
                GetCashBalanceCallCount++;
                return _balances;
            }

            public override List<Holding> GetAccountHoldings() => new();
        }

        private sealed class StubFuturesClient : BinanceFuturesRestApiClient
        {
            private readonly BalanceEntry[] _balances;

            public StubFuturesClient(BalanceEntry[] balances)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", FuturesRestUrl, null)
            {
                _balances = balances;
            }

            public override string CreateListenKey() => "lk-futures";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override BalanceEntry[] GetCashBalance() => _balances;
            public override List<Holding> GetAccountHoldings() => new();
            public override FuturesAccountInformation GetFuturesAccountInformation() => new()
            {
                Assets = _balances.OfType<FutureBalance>().ToList(),
                Positions = new List<FuturePosition>()
            };
        }

        private sealed class StubCrossMarginClient : BinanceCrossMarginRestApiClient
        {
            private readonly BalanceEntry[] _balances;

            public StubCrossMarginClient(BalanceEntry[] balances)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", SpotRestUrl, null)
            {
                _balances = balances;
            }

            public override string CreateListenKey() => "margin-token";
            public override BalanceEntry[] GetCashBalance() => _balances;
            public override AccountInformation GetAccountInformation() => new() { Balances = _balances };
            public override List<Holding> GetAccountHoldings() => new();
        }

        private sealed class StubPmClient : BinancePortfolioMarginRestApiClient
        {
            public StubPmClient()
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret",
                    PmRestUrl, SpotRestUrl, FuturesRestUrl, null)
            {
            }

            public override string CreateListenKey() => "lk-pm";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override bool IsDualSidePosition() => false;
            public override List<Holding> GetAccountHoldings() => new();
            protected override void WaitForRestRateLimit() { }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                if (request.Resource.Contains("/balance", StringComparison.OrdinalIgnoreCase))
                {
                    return new RestResponse
                    {
                        StatusCode = HttpStatusCode.OK,
                        Content = "[{\"asset\":\"USDT\",\"totalWalletBalance\":\"1000\",\"crossMarginFree\":\"800\",\"crossMarginLocked\":\"0\",\"crossMarginBorrowed\":\"0\",\"crossMarginInterest\":\"0\",\"umWalletBalance\":\"200\",\"umUnrealizedPNL\":\"0\"}]",
                        ResponseStatus = ResponseStatus.Completed
                    };
                }

                if (request.Resource.Contains("/account", StringComparison.OrdinalIgnoreCase))
                {
                    return new RestResponse
                    {
                        StatusCode = HttpStatusCode.OK,
                        Content = "{\"actualEquity\":\"1000\",\"accountEquity\":\"1000\",\"totalAvailableBalance\":\"800\",\"accountInitialMargin\":\"0\",\"accountMaintMargin\":\"0\",\"uniMMR\":\"999\"}",
                        ResponseStatus = ResponseStatus.Completed
                    };
                }

                return new RestResponse
                {
                    StatusCode = HttpStatusCode.OK,
                    Content = "[]",
                    ResponseStatus = ResponseStatus.Completed
                };
            }
        }

        private sealed class NoOpWebSocket : IWebSocket
        {
            public bool IsOpen { get; private set; }
#pragma warning disable 67
            public event EventHandler<WebSocketMessage> Message;
            public event EventHandler<WebSocketError> Error;
#pragma warning restore 67
            public event EventHandler Open;
            public event EventHandler<WebSocketCloseData> Closed;
            public void Initialize(string url, string sessionToken = null) { }
            public void Send(string data) { }
            public void Connect() { IsOpen = true; Open?.Invoke(this, EventArgs.Empty); }
            public void Close() { IsOpen = false; Closed?.Invoke(this, new WebSocketCloseData(1000, "closed", true)); }
        }
    }
}
