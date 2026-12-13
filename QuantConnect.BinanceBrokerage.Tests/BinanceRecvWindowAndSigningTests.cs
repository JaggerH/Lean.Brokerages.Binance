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
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Text;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Orders;
using QuantConnect.Orders.Ledger;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies that signed Binance REST endpoints:
    /// 1. Acquire the REST rate limiter BEFORE calling <c>GetNonce()</c> and computing HMAC signatures
    ///    (preventing <c>-1021 Timestamp for this request is outside of the recvWindow</c> during bursts
    ///    and HTTP 429 retries).
    /// 2. Always include <c>recvWindow=10000</c> in both signed GET queries and signed POST/DELETE bodies.
    /// </summary>
    [TestFixture]
    public class BinanceRecvWindowAndSigningTests
    {
        private const string ApiKey = "test-api-key";
        private const string ApiSecret = "test-api-secret-for-recvwindow-verification";
        private const string SpotBaseUrl = "https://demo-api.binance.com";

        [Test]
        public void GetAccountTrades_AcquiresRateLimitBeforeNonce_IncludesRecvWindow_AndRefreshesNonceOnRetry()
        {
            var startUtc = new DateTime(2026, 12, 13, 12, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 12, 13, 12, 30, 0, DateTimeKind.Utc);

            var responses = new Queue<IRestResponse>(new[]
            {
                MakeResponse((HttpStatusCode)429, "{\"code\":-1003,\"msg\":\"Too many requests\"}"),
                MakeResponse(HttpStatusCode.OK, "[]")
            });

            var client = new RecordingSpotRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, responses, initialNonce: 1765600001000L);
            var trades = client.GetAccountTrades("BTCUSDT", startUtc, endUtc, SecurityType.Crypto);

            Assert.IsEmpty(trades);
            Assert.AreEqual(2, client.WireSnapshots.Count);

            CollectionAssert.AreEqual(
                new[]
                {
                    "rate-limit",
                    "get-nonce:1765600001001",
                    "execute:1",
                    "retry-delay:1",
                    "rate-limit",
                    "get-nonce:1765600001002",
                    "execute:2"
                },
                client.Events,
                "GetNonce() must run strictly AFTER WaitForRestRateLimit() on every attempt");

            AssertSignedQueryWire(client.WireSnapshots[0], expectedNonce: 1765600001001L, expectedRecvWindow: 10000L);
            AssertSignedQueryWire(client.WireSnapshots[1], expectedNonce: 1765600001002L, expectedRecvWindow: 10000L);
            Assert.AreNotEqual(client.WireSnapshots[0].WireQuery, client.WireSnapshots[1].WireQuery);
        }

        [Test]
        public void QueryOrderByClientOrderId_AcquiresRateLimitBeforeNonce_IncludesRecvWindow_AndRefreshesNonceOnRetry()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                MakeResponse((HttpStatusCode)429, "{\"code\":-1003,\"msg\":\"Too many requests\"}"),
                MakeResponse(HttpStatusCode.OK, "{\"symbol\":\"BTCUSDT\",\"orderId\":\"998877\",\"clientOrderId\":\"cid-42\",\"status\":\"NEW\",\"executedQty\":\"0\",\"origQty\":\"1\",\"price\":\"100000\"}")
            });

            var client = new RecordingSpotRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, responses, initialNonce: 1765600002000L);
            var result = client.QueryOrderByClientOrderId("BTCUSDT", "cid-42");

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.AreEqual("998877", result.ExchangeOrderId);
            Assert.AreEqual(2, client.WireSnapshots.Count);

            CollectionAssert.AreEqual(
                new[]
                {
                    "rate-limit",
                    "get-nonce:1765600002001",
                    "execute:1",
                    "retry-delay:1",
                    "rate-limit",
                    "get-nonce:1765600002002",
                    "execute:2"
                },
                client.Events);

            AssertSignedQueryWire(client.WireSnapshots[0], expectedNonce: 1765600002001L, expectedRecvWindow: 10000L);
            AssertSignedQueryWire(client.WireSnapshots[1], expectedNonce: 1765600002002L, expectedRecvWindow: 10000L);
            StringAssert.Contains("origClientOrderId=cid-42", client.WireSnapshots[1].WireQuery);
        }

        [Test]
        public void GetMaxBorrowable_AcquiresRateLimitBeforeNonce_IncludesRecvWindow_AndSignsWireQuery()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                MakeResponse(HttpStatusCode.OK, "{\"amount\":\"123.45\",\"borrowLimit\":\"1000\"}")
            });

            var client = new RecordingCrossMarginRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, responses, initialNonce: 1765600003000L);
            var borrowable = client.GetMaxBorrowable("USDT");

            Assert.AreEqual(123.45m, borrowable.Amount);
            Assert.AreEqual(1, client.WireSnapshots.Count);

            CollectionAssert.AreEqual(
                new[] { "rate-limit", "get-nonce:1765600003001", "execute:1" },
                client.Events);

            AssertSignedQueryWire(client.WireSnapshots[0], expectedNonce: 1765600003001L, expectedRecvWindow: 10000L);
            StringAssert.StartsWith("asset=USDT&recvWindow=10000&timestamp=1765600003001&signature=", client.WireSnapshots[0].WireQuery);
        }

        [Test]
        public void ExecuteRestRequestWithSignature_PostBody_IncludesRecvWindowAndRefreshesNonceOnRetry()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                MakeResponse((HttpStatusCode)429, "{\"code\":-1003,\"msg\":\"Too many requests\"}"),
                MakeResponse(HttpStatusCode.OK, "{\"orderId\":\"555\",\"symbol\":\"BTCUSDT\",\"status\":\"NEW\"}")
            });

            var client = new RecordingSpotRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, responses, initialNonce: 1765600004000L);
            var order = new LimitOrder(Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance), 0.1m, 50000m, DateTime.UtcNow);
            var placed = client.PlaceOrder(order);

            Assert.IsTrue(placed);
            Assert.AreEqual(2, client.WireSnapshots.Count);

            CollectionAssert.AreEqual(
                new[]
                {
                    "rate-limit",
                    "get-nonce:1765600004001",
                    "execute:1",
                    "retry-delay:1",
                    "rate-limit",
                    "get-nonce:1765600004002",
                    "execute:2"
                },
                client.Events);

            AssertSignedBodyWire(client.WireSnapshots[0], expectedNonce: 1765600004001L, expectedRecvWindow: 10000L);
            AssertSignedBodyWire(client.WireSnapshots[1], expectedNonce: 1765600004002L, expectedRecvWindow: 10000L);
            Assert.AreNotEqual(client.WireSnapshots[0].BodyText, client.WireSnapshots[1].BodyText);
        }

        [Test]
        public void ExecuteRestRequestWithSignature_SignedGetWithoutBody_IncludesRecvWindowAndRefreshesNonceOnRetry()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                MakeResponse((HttpStatusCode)429, "{\"code\":-1003,\"msg\":\"Too many requests\"}"),
                MakeResponse(HttpStatusCode.OK, "[]")
            });

            var client = new RecordingSpotRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, responses, initialNonce: 1765600005000L);
            var openOrders = client.GetOpenOrders().ToList();

            Assert.IsEmpty(openOrders);
            Assert.AreEqual(2, client.WireSnapshots.Count);

            AssertSignedQueryWire(client.WireSnapshots[0], expectedNonce: 1765600005001L, expectedRecvWindow: 10000L);
            AssertSignedQueryWire(client.WireSnapshots[1], expectedNonce: 1765600005002L, expectedRecvWindow: 10000L);
            StringAssert.StartsWith("recvWindow=10000&timestamp=1765600005001&signature=", client.WireSnapshots[0].WireQuery);
            StringAssert.StartsWith("recvWindow=10000&timestamp=1765600005002&signature=", client.WireSnapshots[1].WireQuery);
        }

        [Test]
        public void GetAccountTrades_RealRateGateBlocksSecondRequest_SecondNonceIsSampledAfterRateGateWait()
        {
            var startUtc = new DateTime(2026, 12, 13, 12, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 12, 13, 12, 30, 0, DateTimeKind.Utc);

            // 1 request per 120ms: the second call MUST block in _restRateLimiter.WaitToProceed()
            using var gate = new RateGate(1, TimeSpan.FromMilliseconds(120));
            var stopwatch = Stopwatch.StartNew();
            var client = new ClockedRateLimitedSpotClient(SpotBaseUrl, ApiKey, ApiSecret, gate, stopwatch);

            client.GetAccountTrades("BTCUSDT", startUtc, endUtc, SecurityType.Crypto);
            var beforeSecondCallMs = stopwatch.ElapsedMilliseconds;
            client.GetAccountTrades("ETHUSDT", startUtc, endUtc, SecurityType.Crypto);

            Assert.AreEqual(2, client.SampledNonces.Count);
            Assert.GreaterOrEqual(
                client.SampledNonces[1] - beforeSecondCallMs,
                80,
                "Second request's GetNonce() must be sampled AFTER RateGate releases it, not before queueing");
        }

        private static void AssertSignedQueryWire(WireSnapshot snapshot, long expectedNonce, long expectedRecvWindow)
        {
            Assert.AreEqual(ApiKey, snapshot.ApiKeyHeader);
            var query = snapshot.WireQuery;

            const string sigMarker = "&signature=";
            var sigIndex = query.LastIndexOf(sigMarker, StringComparison.Ordinal);
            Assert.Greater(sigIndex, 0, $"expected '{sigMarker}' in wire query '{query}'");

            var unsignedPayload = query.Substring(0, sigIndex);
            var signature = query.Substring(sigIndex + sigMarker.Length);

            StringAssert.Contains($"recvWindow={expectedRecvWindow}", unsignedPayload);
            StringAssert.Contains($"timestamp={expectedNonce}", unsignedPayload);
            Assert.AreEqual(
                BinanceExtensions.GetAuthenticationToken(ApiSecret, unsignedPayload),
                signature,
                $"HMAC signature mismatch for unsigned payload '{unsignedPayload}'");
        }

        private static void AssertSignedBodyWire(WireSnapshot snapshot, long expectedNonce, long expectedRecvWindow)
        {
            Assert.AreEqual(ApiKey, snapshot.ApiKeyHeader);
            var body = snapshot.BodyText;
            Assert.IsNotNull(body);

            const string sigMarker = "&signature=";
            var sigIndex = body.LastIndexOf(sigMarker, StringComparison.Ordinal);
            Assert.Greater(sigIndex, 0, $"expected '{sigMarker}' in body '{body}'");

            var unsignedPayload = body.Substring(0, sigIndex);
            var signature = body.Substring(sigIndex + sigMarker.Length);

            StringAssert.DoesNotContain("signature=", unsignedPayload);
            StringAssert.Contains($"recvWindow={expectedRecvWindow}", unsignedPayload);
            StringAssert.Contains($"timestamp={expectedNonce}", unsignedPayload);
            Assert.AreEqual(
                BinanceExtensions.GetAuthenticationToken(ApiSecret, unsignedPayload),
                signature,
                $"HMAC signature mismatch for unsigned body '{unsignedPayload}'");
        }

        private static RestResponse MakeResponse(HttpStatusCode statusCode, string content)
        {
            return new RestResponse
            {
                StatusCode = statusCode,
                Content = content,
                ResponseStatus = ResponseStatus.Completed
            };
        }

        private static WireSnapshot CaptureWire(string baseUrl, string keyHeader, IRestRequest request)
        {
            var wireQuery = new RestClient(baseUrl).BuildUri(request).Query.TrimStart('?');
            var header = request.Parameters
                .FirstOrDefault(p => p.Type == ParameterType.HttpHeader && string.Equals(p.Name, keyHeader, StringComparison.OrdinalIgnoreCase))
                ?.Value as string;
            var bodyParam = request.Parameters.FirstOrDefault(p => p.Type == ParameterType.RequestBody);
            string bodyText = null;
            if (bodyParam?.Value is byte[] bytes)
            {
                bodyText = Encoding.UTF8.GetString(bytes);
            }
            else if (bodyParam?.Value != null)
            {
                bodyText = bodyParam.Value.ToString();
            }

            return new WireSnapshot(wireQuery, bodyText, header);
        }

        private sealed record WireSnapshot(string WireQuery, string BodyText, string ApiKeyHeader);

        private sealed class RecordingSpotRestApiClient : BinanceSpotRestApiClient
        {
            private readonly string _baseUrl;
            private readonly Queue<IRestResponse> _responses;
            private long _nonce;
            private int _executeCount;

            public List<string> Events { get; } = new();
            public List<WireSnapshot> WireSnapshots { get; } = new();

            public RecordingSpotRestApiClient(
                string restApiUrl,
                string apiKey,
                string apiSecret,
                Queue<IRestResponse> responses,
                long initialNonce)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, apiKey, apiSecret, restApiUrl, null)
            {
                _baseUrl = restApiUrl;
                _responses = responses;
                _nonce = initialNonce;
            }

            protected override void WaitForRestRateLimit()
            {
                Events.Add("rate-limit");
            }

            protected override long GetNonce()
            {
                _nonce++;
                Events.Add($"get-nonce:{_nonce}");
                return _nonce;
            }

            protected override bool WaitRetryDelay(int attempt)
            {
                Events.Add($"retry-delay:{attempt}");
                return false;
            }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                _executeCount++;
                Events.Add($"execute:{_executeCount}");
                WireSnapshots.Add(CaptureWire(_baseUrl, KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class RecordingCrossMarginRestApiClient : BinanceCrossMarginRestApiClient
        {
            private readonly string _baseUrl;
            private readonly Queue<IRestResponse> _responses;
            private long _nonce;
            private int _executeCount;

            public List<string> Events { get; } = new();
            public List<WireSnapshot> WireSnapshots { get; } = new();

            public RecordingCrossMarginRestApiClient(
                string restApiUrl,
                string apiKey,
                string apiSecret,
                Queue<IRestResponse> responses,
                long initialNonce)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, apiKey, apiSecret, restApiUrl, null)
            {
                _baseUrl = restApiUrl;
                _responses = responses;
                _nonce = initialNonce;
            }

            protected override void WaitForRestRateLimit()
            {
                Events.Add("rate-limit");
            }

            protected override long GetNonce()
            {
                _nonce++;
                Events.Add($"get-nonce:{_nonce}");
                return _nonce;
            }

            protected override bool WaitRetryDelay(int attempt)
            {
                Events.Add($"retry-delay:{attempt}");
                return false;
            }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                _executeCount++;
                Events.Add($"execute:{_executeCount}");
                WireSnapshots.Add(CaptureWire(_baseUrl, KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class ClockedRateLimitedSpotClient : BinanceSpotRestApiClient
        {
            private readonly Stopwatch _stopwatch;
            public List<long> SampledNonces { get; } = new();

            public ClockedRateLimitedSpotClient(
                string restApiUrl,
                string apiKey,
                string apiSecret,
                RateGate rateGate,
                Stopwatch stopwatch)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, apiKey, apiSecret, restApiUrl, rateGate)
            {
                _stopwatch = stopwatch;
            }

            protected override long GetNonce()
            {
                var elapsed = _stopwatch.ElapsedMilliseconds;
                SampledNonces.Add(elapsed);
                return elapsed;
            }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                return MakeResponse(HttpStatusCode.OK, "[]");
            }
        }
    }
}
