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
using System.Net;
using System.Reflection;
using Moq;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Interfaces;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies that <see cref="BinanceBrokerage.Connect"/> (and its Futures / Portfolio Margin
    /// subclasses) always runs <c>SyncSymbolProperties()</c> at startup before any <c>IsConnected</c>
    /// early-return, without forcing lazy authenticated client creation and without double-fetching.
    /// </summary>
    [TestFixture]
    public class BinanceStartupSyncSymbolPropertiesTests
    {
        private const string SpotDataWs = "wss://demo-stream.binance.com/ws";
        private const string SpotOrderWsApi = "wss://demo-ws-api.binance.com/ws-api/v3";
        private const string SpotRestUrl = "https://demo-api.binance.com";
        private const string FuturesWsUrl = "wss://fstream.binancefuture.com/private/ws";
        private const string FuturesRestUrl = "https://testnet.binancefuture.com";
        private const string PmWsUrl = "wss://fstream.binance.com/pm/ws";
        private const string PmRestUrl = "https://papi.binance.com";

        private const string SpotExchangeInfoJson = @"{""symbols"":[
          {""symbol"":""SYNCSPOTUSDT"",""quoteAsset"":""USDT"",""isSpotTradingAllowed"":true,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.00010000""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""0.10000000"",""minQty"":""1.00000000""},
                        {""filterType"":""NOTIONAL"",""minNotional"":""5.00000000""}]}]}";

        private const string FuturesExchangeInfoJson = @"{""symbols"":[
          {""symbol"":""SYNCFUTUSDT"",""contractType"":""PERPETUAL"",""quoteAsset"":""USDT"",""contractSize"":0,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.00010000""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""1"",""minQty"":""1""},
                        {""filterType"":""MIN_NOTIONAL"",""notional"":""5""}]}]}";

        [Test]
        public void SpotConnect_WhenLazyApiClientNotCreatedYet_SyncsSymbolPropertiesWithoutCreatingLazyClient()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubSpotExchangeInfoClient(new Queue<IRestResponse>(new[]
            {
                Ok(SpotExchangeInfoJson)
            }));

            using var brokerage = new TestSpotSyncBrokerage(ws, client, CreateAlgorithm(AccountType.Cash));

            // Pre-condition: _apiClientLazy has not been created yet, so IsConnected is true!
            Assert.IsFalse(brokerage.IsApiClientCreated);
            Assert.IsTrue(brokerage.IsConnected);

            brokerage.Connect();

            Assert.AreEqual(1, client.ExchangeInfoCallCount,
                "Connect() must sync exchangeInfo at startup even when IsConnected is true because _apiClientLazy is not yet created");
            Assert.IsFalse(brokerage.IsApiClientCreated,
                "Startup SyncSymbolProperties() must use GetPublicApiClient() and must NOT force lazy authenticated client creation");

            var props = SymbolPropertiesDatabase.FromDataFolder()
                .GetSymbolProperties(Market.Binance, Symbol.Create("SYNCSPOTUSDT", SecurityType.Crypto, Market.Binance), SecurityType.Crypto, "USDT");
            Assert.AreEqual(0.0001m, props.MinimumPriceVariation);

            // Second Connect() while already synced and connected must NOT re-fetch exchangeInfo
            brokerage.Connect();
            Assert.AreEqual(1, client.ExchangeInfoCallCount);
        }

        [Test]
        public void FuturesConnect_WhenApiClientAlreadyCreatedAndWebSocketOpen_StillSyncsSymbolPropertiesOnce()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubFuturesExchangeInfoClient(new Queue<IRestResponse>(new[]
            {
                Ok(FuturesExchangeInfoJson)
            }));

            using var brokerage = new TestFuturesSyncBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            // Simulate BrokerageSetupHandler calling GetCashBalance() BEFORE Connect():
            // triggers _apiClientLazy creation and opens the private WS (WebSocket.IsOpen == true -> IsConnected == true).
            _ = brokerage.GetCashBalance();
            Assert.IsTrue(brokerage.IsApiClientCreated);
            Assert.IsTrue(ws.IsOpen);
            Assert.IsTrue(brokerage.IsConnected);
            Assert.AreEqual(0, client.ExchangeInfoCallCount);

            brokerage.Connect();

            Assert.AreEqual(1, client.ExchangeInfoCallCount,
                "Connect() must sync exchangeInfo at startup even when GetCashBalance() already opened the WS");

            var props = SymbolPropertiesDatabase.FromDataFolder()
                .GetSymbolProperties(Market.Binance, Symbol.Create("SYNCFUTUSDT", SecurityType.CryptoFuture, Market.Binance), SecurityType.CryptoFuture, "USDT");
            Assert.AreEqual(0.0001m, props.MinimumPriceVariation);

            // Calling Connect() again while synced and connected is a no-op
            brokerage.Connect();
            Assert.AreEqual(1, client.ExchangeInfoCallCount);
        }

        [Test]
        public void Connect_WhenFirstSyncFailsOrThrows_RetriesOnNextConnectWithoutDoubleFetching()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubFuturesExchangeInfoClient(new Queue<IRestResponse>(new[]
            {
                // Attempt 1: empty symbols (failed)
                Ok("{\"symbols\":[]}"),
                // Attempt 2: HTTP 500 (failed)
                new RestResponse { StatusCode = HttpStatusCode.InternalServerError, Content = "err" },
                // Attempt 3: valid exchangeInfo (succeeds)
                Ok(FuturesExchangeInfoJson)
            }));
            client.ThrowOnNextExchangeInfo = false;

            using var brokerage = new TestFuturesSyncBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            // First Connect(): fails with empty symbols -> not marked synced
            brokerage.Connect();
            Assert.AreEqual(1, client.ExchangeInfoCallCount);

            // Second Connect(): retries because previous attempt failed -> HTTP 500 -> still not marked synced
            brokerage.Connect();
            Assert.AreEqual(2, client.ExchangeInfoCallCount);

            // Third Connect() with thrown exception -> caught safely, still not marked synced
            client.ThrowOnNextExchangeInfo = true;
            brokerage.Connect();
            Assert.AreEqual(3, client.ExchangeInfoCallCount);

            // Fourth Connect(): succeeds -> marked synced
            client.ThrowOnNextExchangeInfo = false;
            brokerage.Connect();
            Assert.AreEqual(4, client.ExchangeInfoCallCount);

            // Fifth Connect(): already synced and connected -> no redundant fetch
            brokerage.Connect();
            Assert.AreEqual(4, client.ExchangeInfoCallCount);
        }

        [Test]
        public void Connect_WhenDisconnectedAndUnsynced_DoesNotDoubleFetch_AndRefreshesOnceOnLaterReconnect()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubFuturesExchangeInfoClient(new Queue<IRestResponse>(new[]
            {
                Ok(FuturesExchangeInfoJson),
                Ok(FuturesExchangeInfoJson)
            }));

            using var brokerage = new TestFuturesSyncBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            // Create ApiClient (WS opens), then simulate disconnect before startup Connect() runs ->
            // _apiClientLazy created, WebSocket.IsOpen == false (IsConnected == false), not yet synced.
            _ = brokerage.GetCashBalance();
            ws.RaiseClose("disconnected before Connect");
            Assert.IsTrue(brokerage.IsApiClientCreated);
            Assert.IsFalse(brokerage.IsConnected);

            // First Connect() while !IsConnected AND unsynced -> syncs ONCE (not twice!) and connects WS
            brokerage.Connect();
            Assert.AreEqual(1, client.ExchangeInfoCallCount,
                "A single Connect() when !IsConnected and unsynced must NOT fetch exchangeInfo twice");
            Assert.IsTrue(brokerage.IsConnected);

            // Simulate daily disconnect + reconnect -> refreshes exchangeInfo ONCE
            ws.RaiseClose("23.5h reconnect");
            Assert.IsFalse(brokerage.IsConnected);
            brokerage.Connect();
            Assert.AreEqual(2, client.ExchangeInfoCallCount,
                "Reconnect after disconnect must refresh exchangeInfo once");
        }

        [Test]
        public void PortfolioMarginConnect_SyncsSpotAndFuturesOnce_AndRetriesIfEitherFailed()
        {
            var ws = new FakeWebSocket { AutoOpenOnConnect = true };
            var client = new StubPmExchangeInfoClient(
                spotResponses: new Queue<IRestResponse>(new[]
                {
                    Ok(SpotExchangeInfoJson),
                    Ok(SpotExchangeInfoJson)
                }),
                futuresResponses: new Queue<IRestResponse>(new[]
                {
                    // First attempt: futures fails -> SymbolPropertiesSynced stays false
                    new RestResponse { StatusCode = HttpStatusCode.InternalServerError, Content = "err" },
                    // Second attempt: both succeed -> SymbolPropertiesSynced becomes true
                    Ok(FuturesExchangeInfoJson)
                }));

            using var brokerage = new TestPmSyncBrokerage(ws, client, CreateAlgorithm(AccountType.Margin));

            // First Connect(): spot succeeds, futures fails -> 1 spot + 1 futures call (NOT double-fetched!)
            brokerage.Connect();
            Assert.AreEqual(1, client.SpotExchangeInfoCalls);
            Assert.AreEqual(1, client.FuturesExchangeInfoCalls);

            // Second Connect(): retries because futures failed on first attempt -> now both succeed
            brokerage.Connect();
            Assert.AreEqual(2, client.SpotExchangeInfoCalls);
            Assert.AreEqual(2, client.FuturesExchangeInfoCalls);

            // Third Connect(): already synced and connected -> zero redundant calls
            brokerage.Connect();
            Assert.AreEqual(2, client.SpotExchangeInfoCalls);
            Assert.AreEqual(2, client.FuturesExchangeInfoCalls);
        }

        private static IRestResponse Ok(string content) => new RestResponse
        {
            StatusCode = HttpStatusCode.OK,
            Content = content,
            ResponseStatus = ResponseStatus.Completed
        };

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

        private static bool IsLazyCreated(BinanceBrokerage brokerage)
        {
            var field = typeof(BinanceBrokerage).GetField("_apiClientLazy", BindingFlags.Instance | BindingFlags.NonPublic);
            var lazy = field?.GetValue(brokerage) as Lazy<BinanceBaseRestApiClient>;
            return lazy?.IsValueCreated == true;
        }

        private sealed class TestSpotSyncBrokerage : BinanceBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestSpotSyncBrokerage(IWebSocket ws, BinanceBaseRestApiClient apiClient, IAlgorithm algorithm)
                : base(Market.Binance)
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(SpotDataWs, SpotOrderWsApi, SpotRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            public bool IsApiClientCreated => IsLazyCreated(this);
            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestFuturesSyncBrokerage : BinanceFuturesBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinanceBaseRestApiClient _apiClient;

            public TestFuturesSyncBrokerage(IWebSocket ws, BinanceBaseRestApiClient apiClient, IAlgorithm algorithm)
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(FuturesWsUrl, FuturesWsUrl, FuturesRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            public bool IsApiClientCreated => IsLazyCreated(this);
            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class TestPmSyncBrokerage : BinancePortfolioMarginBrokerage
        {
            private readonly IWebSocket _ws;
            private readonly BinancePortfolioMarginRestApiClient _apiClient;

            public TestPmSyncBrokerage(IWebSocket ws, BinancePortfolioMarginRestApiClient apiClient, IAlgorithm algorithm)
            {
                _ws = ws;
                _apiClient = apiClient;
                Initialize(PmWsUrl, PmWsUrl, PmRestUrl, "key", "secret", algorithm, null, null, Market.Binance);
            }

            protected override IWebSocket CreateWebSocket() => _ws;
            protected override void OnListenKeyExpired() { }
            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _apiClient;
        }

        private sealed class StubSpotExchangeInfoClient : BinanceGlobalSpotRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            public int ExchangeInfoCallCount { get; private set; }

            public StubSpotExchangeInfoClient(Queue<IRestResponse> responses)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", SpotRestUrl, null)
            {
                _responses = responses;
            }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                if (request.Resource.Contains("exchangeInfo", StringComparison.OrdinalIgnoreCase))
                {
                    ExchangeInfoCallCount++;
                    return _responses.Count > 0 ? _responses.Dequeue() : Ok("{\"symbols\":[]}");
                }
                return Ok("{}");
            }

            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();
        }

        private sealed class StubFuturesExchangeInfoClient : BinanceFuturesRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            public int ExchangeInfoCallCount { get; private set; }
            public bool ThrowOnNextExchangeInfo { get; set; }

            public StubFuturesExchangeInfoClient(Queue<IRestResponse> responses)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", FuturesRestUrl, null)
            {
                _responses = responses;
            }

            public override string CreateListenKey() => "lk-futures";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override BalanceEntry[] GetCashBalance() => Array.Empty<BalanceEntry>();

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                if (request.Resource.Contains("exchangeInfo", StringComparison.OrdinalIgnoreCase))
                {
                    ExchangeInfoCallCount++;
                    if (ThrowOnNextExchangeInfo)
                    {
                        throw new InvalidOperationException("simulated network timeout");
                    }
                    return _responses.Count > 0 ? _responses.Dequeue() : Ok("{\"symbols\":[]}");
                }
                return Ok("{}");
            }
        }

        private sealed class StubPmExchangeInfoClient : BinancePortfolioMarginRestApiClient
        {
            private readonly Queue<IRestResponse> _spotResponses;
            private readonly Queue<IRestResponse> _futuresResponses;

            public int SpotExchangeInfoCalls { get; private set; }
            public int FuturesExchangeInfoCalls { get; private set; }

            public StubPmExchangeInfoClient(Queue<IRestResponse> spotResponses, Queue<IRestResponse> futuresResponses)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret",
                    PmRestUrl, SpotRestUrl, FuturesRestUrl, null)
            {
                _spotResponses = spotResponses;
                _futuresResponses = futuresResponses;
            }

            public override string CreateListenKey() => "lk-pm";
            public override bool SessionKeepAlive() => true;
            public override void StopSession() { }
            public override bool IsDualSidePosition() => false;

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                if (request.Resource.Contains("/fapi/v1/exchangeInfo", StringComparison.OrdinalIgnoreCase))
                {
                    FuturesExchangeInfoCalls++;
                    return _futuresResponses.Count > 0 ? _futuresResponses.Dequeue() : Ok("{\"symbols\":[]}");
                }
                if (request.Resource.Contains("/api/v3/exchangeInfo", StringComparison.OrdinalIgnoreCase))
                {
                    SpotExchangeInfoCalls++;
                    return _spotResponses.Count > 0 ? _spotResponses.Dequeue() : Ok("{\"symbols\":[]}");
                }
                return Ok("{}");
            }
        }

        private sealed class FakeWebSocket : IWebSocket
        {
            public bool AutoOpenOnConnect { get; set; }
            public bool IsOpen { get; private set; }

#pragma warning disable 67
            public event EventHandler<WebSocketMessage> Message;
            public event EventHandler<WebSocketError> Error;
#pragma warning restore 67
            public event EventHandler Open;
            public event EventHandler<WebSocketCloseData> Closed;

            public void Initialize(string url, string sessionToken = null) { }
            public void Send(string data) { }

            public void Connect()
            {
                if (AutoOpenOnConnect)
                {
                    IsOpen = true;
                    Open?.Invoke(this, EventArgs.Empty);
                }
            }

            public void Close()
            {
                if (IsOpen)
                {
                    RaiseClose("closed");
                }
            }

            public void RaiseClose(string reason)
            {
                IsOpen = false;
                Closed?.Invoke(this, new WebSocketCloseData(1000, reason, true));
            }
        }
    }
}
