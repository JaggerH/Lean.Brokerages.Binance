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
using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Algorithm.Framework.Risk.MarginDefense;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Converters;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Interfaces;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies live Binance USD-M Futures margin-slot publishing from <c>GET /fapi/v2/account</c>:
    /// converter parsing (full and legacy/minimal fixtures), single-HTTP-call sweep &amp; startup
    /// <c>GetAccountHoldings()</c>, exact <see cref="BrokerageDataService.AccountMarginData"/>
    /// field mapping compatible with <see cref="BrokerageMarginRatioSource"/>, Coin-M exclusion,
    /// and non-interference with Spot free cash.
    /// </summary>
    [TestFixture]
    public class BinanceFuturesMarginSlotTests
    {
        private const string FuturesWsUrl = "wss://fstream.binancefuture.com/private/ws";
        private const string FuturesRestUrl = "https://testnet.binancefuture.com";
        private const string CoinFuturesRestUrl = "https://dapi.binance.com";

        private const string RealisticUmAccountJson = @"{
            ""feeTier"": 0,
            ""canTrade"": true,
            ""canDeposit"": true,
            ""canWithdraw"": true,
            ""updateTime"": 1765700123000,
            ""multiAssetsMargin"": false,
            ""totalInitialMargin"": ""2000.00000000"",
            ""totalMaintMargin"": ""250.00000000"",
            ""totalWalletBalance"": ""9850.50000000"",
            ""totalUnrealizedProfit"": ""149.50000000"",
            ""totalMarginBalance"": ""10000.00000000"",
            ""totalPositionInitialMargin"": ""2000.00000000"",
            ""totalOpenOrderInitialMargin"": ""0.00000000"",
            ""totalCrossWalletBalance"": ""9850.50000000"",
            ""totalCrossUnPnl"": ""149.50000000"",
            ""availableBalance"": ""8000.00000000"",
            ""maxWithdrawAmount"": ""7850.50000000"",
            ""assets"": [
                {
                    ""asset"": ""USDT"",
                    ""walletBalance"": ""9850.50000000"",
                    ""unrealizedProfit"": ""149.50000000"",
                    ""marginBalance"": ""10000.00000000"",
                    ""maintMargin"": ""250.00000000"",
                    ""initialMargin"": ""2000.00000000"",
                    ""availableBalance"": ""8000.00000000""
                },
                {
                    ""asset"": ""BNB"",
                    ""walletBalance"": ""0.00000000"",
                    ""availableBalance"": ""0.00000000""
                }
            ],
            ""positions"": [
                {
                    ""symbol"": ""BTCUSDT"",
                    ""initialMargin"": ""2000.00000000"",
                    ""maintMargin"": ""250.00000000"",
                    ""unrealizedProfit"": ""149.50000000"",
                    ""positionAmt"": ""-0.150"",
                    ""entryPrice"": ""65000.0""
                },
                {
                    ""symbol"": ""ETHUSDT"",
                    ""positionAmt"": ""0.000"",
                    ""entryPrice"": ""0.0""
                }
            ]
        }";

        private const string FlatUmAccountJson = @"{
            ""updateTime"": 0,
            ""totalInitialMargin"": ""0.00000000"",
            ""totalMaintMargin"": ""0.00000000"",
            ""totalWalletBalance"": ""5000.00000000"",
            ""totalUnrealizedProfit"": ""0.00000000"",
            ""totalMarginBalance"": ""5000.00000000"",
            ""availableBalance"": ""5000.00000000"",
            ""assets"": [
                {
                    ""asset"": ""USDT"",
                    ""walletBalance"": ""5000.00000000"",
                    ""availableBalance"": ""5000.00000000""
                }
            ],
            ""positions"": []
        }";

        private const string LegacyMinimalAccountJson = @"{
            ""assets"": [
                {
                    ""asset"": ""USDT"",
                    ""walletBalance"": ""1234.56"",
                    ""availableBalance"": ""1200.00""
                }
            ],
            ""positions"": [
                {
                    ""symbol"": ""ETHUSDT"",
                    ""positionAmt"": ""1.5"",
                    ""entryPrice"": ""3000.0""
                }
            ]
        }";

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
        public void FuturesAccountConverter_ParsesRealisticUmAccountJson_WithMarginTotalsAssetsAndPositions()
        {
            var account = JsonConvert.DeserializeObject<FuturesAccountInformation>(
                RealisticUmAccountJson,
                new FuturesAccountConverter());

            Assert.NotNull(account);
            Assert.AreEqual(10000.0m, account.TotalMarginBalance);
            Assert.AreEqual(8000.0m, account.AvailableBalance);
            Assert.AreEqual(2000.0m, account.TotalInitialMargin);
            Assert.AreEqual(250.0m, account.TotalMaintMargin);
            Assert.AreEqual(9850.5m, account.TotalWalletBalance);
            Assert.AreEqual(149.5m, account.TotalUnrealizedProfit);
            Assert.AreEqual(1765700123000L, account.UpdateTime);

            Assert.NotNull(account.Assets);
            Assert.AreEqual(2, account.Assets.Count);
            Assert.AreEqual("USDT", account.Assets[0].Asset);
            Assert.AreEqual(9850.5m, account.Assets[0].WalletBalance);
            Assert.AreEqual(8000.0m, account.Assets[0].AvailableBalance);

            Assert.NotNull(account.Positions);
            Assert.AreEqual(2, account.Positions.Count);
            Assert.AreEqual("BTCUSDT", account.Positions[0].Symbol);
            Assert.AreEqual(-0.15m, account.Positions[0].PositionAmt);
            Assert.AreEqual(65000.0m, account.Positions[0].EntryPrice);

            // Default deserialization (via [JsonConverter(typeof(FuturesAccountConverter))]) matches identically
            var defaultDeserialized = JsonConvert.DeserializeObject<FuturesAccountInformation>(RealisticUmAccountJson);
            Assert.AreEqual(account.TotalMarginBalance, defaultDeserialized.TotalMarginBalance);
            Assert.AreEqual(account.AvailableBalance, defaultDeserialized.AvailableBalance);
            Assert.AreEqual(account.TotalMaintMargin, defaultDeserialized.TotalMaintMargin);

            // Backward compatibility: AccountInformation conversion for GetCashBalance() still works
            var accountInfo = JsonConvert.DeserializeObject<AccountInformation>(
                RealisticUmAccountJson,
                new FuturesAccountConverter());
            Assert.NotNull(accountInfo);
            Assert.AreEqual(2, accountInfo.Balances.Length);
            Assert.AreEqual(9850.5m, accountInfo.Balances[0].Amount);
        }

        [Test]
        public void FuturesAccountConverter_LegacyOrCoinMJsonWithoutMarginFields_LeavesNullableFieldsNullWithoutThrowing()
        {
            var account = JsonConvert.DeserializeObject<FuturesAccountInformation>(
                LegacyMinimalAccountJson,
                new FuturesAccountConverter());

            Assert.NotNull(account);
            Assert.IsNull(account.TotalMarginBalance);
            Assert.IsNull(account.AvailableBalance);
            Assert.IsNull(account.TotalInitialMargin);
            Assert.IsNull(account.TotalMaintMargin);
            Assert.IsNull(account.TotalWalletBalance);
            Assert.IsNull(account.TotalUnrealizedProfit);
            Assert.AreEqual(0L, account.UpdateTime);
            Assert.AreEqual(1, account.Assets.Count);
            Assert.AreEqual(1, account.Positions.Count);
            Assert.AreEqual("ETHUSDT", account.Positions[0].Symbol);

            // Empty strings and missing arrays also parse gracefully without throwing
            var emptyStringsJson = @"{
                ""totalMarginBalance"": """",
                ""availableBalance"": null,
                ""totalInitialMargin"": "" "",
                ""totalMaintMargin"": """"
            }";
            var emptyParsed = JsonConvert.DeserializeObject<FuturesAccountInformation>(
                emptyStringsJson,
                new FuturesAccountConverter());
            Assert.NotNull(emptyParsed);
            Assert.IsNull(emptyParsed.TotalMarginBalance);
            Assert.IsNull(emptyParsed.AvailableBalance);
            Assert.IsNull(emptyParsed.TotalInitialMargin);
            Assert.IsNull(emptyParsed.TotalMaintMargin);
            Assert.IsEmpty(emptyParsed.Assets);
            Assert.IsEmpty(emptyParsed.Positions);
        }

        [Test]
        public void SweepAccountWithMargin_AndGetAccountHoldings_PublishExactMarginSlot_WithSingleHttpCall()
        {
            var client = new CapturingFuturesRestApiClient(RealisticUmAccountJson);
            using var brokerage = new TestFuturesBrokerage(client, CreateAlgorithm(AccountType.Margin));

            // GetAccountHoldings() is called at startup by BrokerageSetupHandler before the 60s poll timer
            var holdings = brokerage.GetAccountHoldings();

            Assert.AreEqual(1, client.CapturedRequests.Count,
                "GetAccountHoldings() -> SweepAccountWithMargin() must issue exactly ONE GET /fapi/v2/account request");
            Assert.AreEqual("/fapi/v2/account", client.CapturedRequests[0].Resource);
            Assert.AreEqual(Method.GET, client.CapturedRequests[0].Method);

            // Holdings returned from the same snapshot (only non-zero position BTCUSDT)
            Assert.AreEqual(1, holdings.Count);
            Assert.AreEqual("BTCUSDT", holdings[0].Symbol.Value);
            Assert.AreEqual(SecurityType.CryptoFuture, holdings[0].Symbol.SecurityType);
            Assert.AreEqual(-0.15m, holdings[0].Quantity);
            Assert.AreEqual(65000.0m, holdings[0].AveragePrice);

            // Live margin slot published under Market.Binance
            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(10000.0m, margin.TotalEquity);
            Assert.AreEqual(10000.0m, margin.MarginBalance);
            Assert.AreEqual(8000.0m, margin.AvailableMargin);
            Assert.AreEqual(2000.0m, margin.InitialMarginUsed);
            Assert.AreEqual(250.0m, margin.MaintenanceMarginUsed);
            Assert.AreEqual(10000.0m / 2000.0m, margin.InitialMarginRate);
            Assert.AreEqual(10000.0m / 250.0m, margin.MaintenanceMarginRate);
            Assert.AreEqual(0m, margin.TotalLiability);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(1765700123000L), margin.VenueTimeUtc);
            Assert.AreNotEqual(default(DateTime), margin.LastUpdated);

            // BrokerageMarginRatioSource compatibility (1 = liquidation line)
            var ratioSource = new BrokerageMarginRatioSource(Market.Binance, liquidationLine: 1m);
            var now = DateTime.UtcNow;
            Assert.AreEqual(40m, ratioSource.Ratio(now));
            Assert.IsFalse(ratioSource.IsFreshFlat(now));

            // Balances, positions, and liveness heartbeats also written from the same single sweep
            Assert.IsTrue(BrokerageDataService.Instance.TryGetCurrencyBalance(Market.Binance, "USDT", out var usdt));
            Assert.AreEqual(9850.5m, usdt.Equity);
            Assert.AreEqual(8000.0m, usdt.AvailableBalance);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "positions-snapshot", out _));
            Assert.IsTrue(BrokerageDataService.Instance.TryGetChannelHeartbeat(Market.Binance, "account-poll", out _));

            // SpotFreeCash MUST stay false for BinanceFuturesBrokerage
            Assert.IsFalse(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out _, out _),
                "BinanceFuturesBrokerage must never publish SpotFreeCash");
        }

        [Test]
        public void SweepAccountWithMargin_FlatAccount_PublishesZeroRates_AndIsFreshFlatTrue()
        {
            var client = new CapturingFuturesRestApiClient(FlatUmAccountJson);
            using var brokerage = new TestFuturesBrokerage(client, CreateAlgorithm(AccountType.Margin));

            var holdings = brokerage.SweepForTest(client);

            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.IsEmpty(holdings);

            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var margin));
            Assert.AreEqual(5000.0m, margin.TotalEquity);
            Assert.AreEqual(5000.0m, margin.MarginBalance);
            Assert.AreEqual(5000.0m, margin.AvailableMargin);
            Assert.AreEqual(0m, margin.InitialMarginUsed);
            Assert.AreEqual(0m, margin.MaintenanceMarginUsed);
            Assert.AreEqual(0m, margin.InitialMarginRate, "InitialMarginRate must be 0 when totalInitialMargin == 0");
            Assert.AreEqual(0m, margin.MaintenanceMarginRate, "MaintenanceMarginRate must be 0 when flat (totalMaintMargin == 0)");
            Assert.AreEqual(default(DateTime), margin.VenueTimeUtc, "updateTime == 0 means venue reported no clock");

            // BrokerageMarginRatioSource must recognize flat account as fresh-flat (infinite headroom)
            var ratioSource = new BrokerageMarginRatioSource(Market.Binance, liquidationLine: 1m);
            var now = DateTime.UtcNow;
            Assert.IsNull(ratioSource.Ratio(now));
            Assert.IsTrue(ratioSource.IsFreshFlat(now),
                "Flat USD-M Futures account with positive equity and 0 maintenance margin must satisfy IsFreshFlat");

            Assert.IsFalse(BrokerageDataService.Instance.TryGetSpotFreeCash(Market.Binance, "USDT", out _, out _));
        }

        [Test]
        public void SweepAccountWithMargin_LegacyJsonWithoutMarginFields_DoesNotWriteOrOverwriteMarginSlot()
        {
            var client = new CapturingFuturesRestApiClient(LegacyMinimalAccountJson);
            using var brokerage = new TestFuturesBrokerage(client, CreateAlgorithm(AccountType.Margin));

            // 1. Empty slot stays empty when payload omits margin fields
            var holdings = brokerage.SweepForTest(client);
            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.AreEqual(1, holdings.Count);
            Assert.IsFalse(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _),
                "Missing margin fields must not write a garbage 0/0 margin slot");

            // 2. Existing valid slot is NOT overwritten by a payload missing margin fields
            BrokerageDataService.Instance.UpdateMargin(Market.Binance, new BrokerageDataService.AccountMarginData
            {
                TotalEquity = 7777m,
                AvailableMargin = 6666m,
                MarginBalance = 7777m,
                MaintenanceMarginUsed = 100m,
                MaintenanceMarginRate = 77.77m
            });

            brokerage.SweepForTest(client);
            Assert.IsTrue(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out var preserved));
            Assert.AreEqual(7777m, preserved.TotalEquity);
            Assert.AreEqual(6666m, preserved.AvailableMargin);
        }

        [Test]
        public void CoinFuturesClient_UsesDapiPrefix_AndIsExcludedFromUsdMarginSlot()
        {
            var coinClient = new CapturingCoinFuturesRestApiClient(LegacyMinimalAccountJson);
            var account = coinClient.GetFuturesAccountInformation();

            Assert.AreEqual(1, coinClient.CapturedRequests.Count);
            Assert.AreEqual("/dapi/v1/account", coinClient.CapturedRequests[0].Resource);
            Assert.NotNull(account);
            Assert.IsNull(account.TotalMarginBalance);

            // Even if a Coin-M client is passed to BinanceFuturesBrokerage.SweepAccountWithMargin,
            // it falls back to base and never writes the USD-denominated margin slot.
            var coinClientWithNumbers = new CapturingCoinFuturesRestApiClient(RealisticUmAccountJson);
            using var futuresBrokerage = new TestFuturesBrokerage(coinClientWithNumbers, CreateAlgorithm(AccountType.Margin));
            futuresBrokerage.SweepForTest(coinClientWithNumbers);

            Assert.IsFalse(BrokerageDataService.Instance.TryGetMargin(Market.Binance, out _),
                "Coin-M futures client must not publish to the USD-denominated margin slot");
        }

        private static IAlgorithm CreateAlgorithm(AccountType accountType)
        {
            var brokerageModel = new Mock<IBrokerageModel>();
            brokerageModel.Setup(m => m.AccountType).Returns(accountType);

            var securities = new SecurityManager(new TimeKeeper(DateTime.UtcNow, TimeZones.Utc));
            var transactions = new SecurityTransactionManager(null, securities);
            transactions.SetOrderProcessor(new Mock<IOrderProcessor>().Object);

            var algorithm = new Mock<IAlgorithm>();
            algorithm.Setup(a => a.BrokerageModel).Returns(brokerageModel.Object);
            algorithm.Setup(a => a.Securities).Returns(securities);
            algorithm.Setup(a => a.Transactions).Returns(transactions);
            return algorithm.Object;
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

            public List<Holding> SweepForTest(BinanceBaseRestApiClient apiClient) => SweepAccountWithMargin(apiClient);
            protected override IWebSocket CreateWebSocket() => new NoOpWebSocket();
            protected override void SyncSymbolProperties() { }
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class CapturingFuturesRestApiClient : BinanceFuturesRestApiClient
        {
            private readonly string _accountJson;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public CapturingFuturesRestApiClient(string accountJson)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", FuturesRestUrl, null)
            {
                _accountJson = accountJson;
            }

            public override string CreateListenKey() => "lk-futures";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            protected override void WaitForRestRateLimit() { }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return new RestResponse
                {
                    StatusCode = HttpStatusCode.OK,
                    Content = _accountJson,
                    ResponseStatus = ResponseStatus.Completed
                };
            }
        }

        private sealed class CapturingCoinFuturesRestApiClient : BinanceCoinFuturesRestApiClient
        {
            private readonly string _accountJson;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public CapturingCoinFuturesRestApiClient(string accountJson)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", CoinFuturesRestUrl, null)
            {
                _accountJson = accountJson;
            }

            public override string CreateListenKey() => "lk-coin-futures";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            protected override void WaitForRestRateLimit() { }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return new RestResponse
                {
                    StatusCode = HttpStatusCode.OK,
                    Content = _accountJson,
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
