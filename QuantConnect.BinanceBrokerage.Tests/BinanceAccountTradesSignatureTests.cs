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
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Securities;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies that signed Binance REST requests sign the exact RFC 3986 percent-encoded query/body
    /// string transmitted over the wire by RestSharp — especially for non-ASCII symbols such as
    /// <c>币安人生USDT</c>, where signing unescaped UTF-8 while RestSharp percent-encodes the HTTP URI
    /// causes Binance to reject the call with <c>-1022 Signature for this request is not valid</c>.
    /// </summary>
    [TestFixture]
    public class BinanceAccountTradesSignatureTests
    {
        private const string ApiKey = "test-api-key";
        private const string ApiSecret = "test-api-secret-for-hmac-verification";
        private const string SpotBaseUrl = "https://demo-api.binance.com";
        private const string FuturesBaseUrl = "https://testnet.binancefuture.com";
        private const long FixedNonce = 1765500000123L;

        [TestCase("BTCUSDT", "BTCUSDT")]
        [TestCase("币安人生USDT", "%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT")]
        public void GetAccountTrades_WireQueryStringMatchesHmacSignatureByteForByte(string symbol, string expectedEncodedSymbol)
        {
            var startUtc = new DateTime(2026, 12, 12, 8, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 12, 12, 8, 30, 0, DateTimeKind.Utc);

            var client = new CapturingSpotRestApiClient(SpotBaseUrl, ApiKey, ApiSecret, FixedNonce);
            var trades = client.GetAccountTrades(symbol, startUtc, endUtc, SecurityType.Crypto);

            Assert.IsEmpty(trades);
            Assert.AreEqual(1, client.CapturedRequests.Count);

            var request = client.CapturedRequests[0];
            var wireUri = new RestClient(SpotBaseUrl).BuildUri(request);
            var wireQuery = wireUri.Query.TrimStart('?');

            const string sigMarker = "&signature=";
            var sigIndex = wireQuery.LastIndexOf(sigMarker, StringComparison.Ordinal);
            Assert.Greater(sigIndex, 0, $"expected '{sigMarker}' in wire query '{wireQuery}'");

            var wirePayload = wireQuery.Substring(0, sigIndex);
            var transmittedSignature = wireQuery.Substring(sigIndex + sigMarker.Length);

            var startMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(startUtc);
            var endMs = (long)Time.DateTimeToUnixTimeStampMilliseconds(endUtc);
            var expectedPayload = $"symbol={expectedEncodedSymbol}&startTime={startMs}&endTime={endMs}&limit=1000&recvWindow=10000&timestamp={FixedNonce}";

            // Exact byte-for-byte match: no double-encoding (%25) and no raw unescaped UTF-8 mismatch
            Assert.AreEqual(expectedPayload, wirePayload);

            var expectedSignature = BinanceExtensions.GetAuthenticationToken(ApiSecret, wirePayload);
            Assert.AreEqual(expectedSignature, transmittedSignature,
                "HMAC-SHA256 signature must be computed over the exact percent-encoded HTTP wire query string");
        }

        [Test]
        public void GetAccountTrades_FuturesSymbolLess_OmitsSymbolAndMatchesHmacSignature()
        {
            var startUtc = new DateTime(2026, 12, 12, 8, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 12, 12, 9, 0, 0, DateTimeKind.Utc);

            var client = new CapturingFuturesRestApiClient(FuturesBaseUrl, ApiKey, ApiSecret, FixedNonce);
            var trades = client.GetAccountTrades(null, startUtc, endUtc, SecurityType.CryptoFuture);

            Assert.IsEmpty(trades);
            Assert.AreEqual(1, client.CapturedRequests.Count);

            var wireUri = new RestClient(FuturesBaseUrl).BuildUri(client.CapturedRequests[0]);
            var wireQuery = wireUri.Query.TrimStart('?');

            const string sigMarker = "&signature=";
            var sigIndex = wireQuery.LastIndexOf(sigMarker, StringComparison.Ordinal);
            var wirePayload = wireQuery.Substring(0, sigIndex);
            var transmittedSignature = wireQuery.Substring(sigIndex + sigMarker.Length);

            StringAssert.DoesNotContain("symbol=", wirePayload);
            StringAssert.Contains("recvWindow=10000", wirePayload);
            Assert.AreEqual(BinanceExtensions.GetAuthenticationToken(ApiSecret, wirePayload), transmittedSignature);
        }

        [Test]
        public void BuildOrderQueryString_NonAsciiSymbol_EscapesSymbolForConsistentSigning()
        {
            var query = BinanceBaseRestApiClient.BuildOrderQueryString("币安人生USDT", "ln-1-abc", FixedNonce);
            Assert.AreEqual($"symbol=%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT&origClientOrderId=ln-1-abc&recvWindow=10000&timestamp={FixedNonce}", query);

            var signature = BinanceExtensions.GetAuthenticationToken(ApiSecret, query);
            var request = new RestRequest($"/api/v3/order?{query}&signature={signature}", Method.GET);
            var wireQuery = new RestClient(SpotBaseUrl).BuildUri(request).Query.TrimStart('?');

            Assert.AreEqual($"{query}&signature={signature}", wireQuery);
        }

        [Test]
        public void ToEncodedQueryString_NonAsciiSymbol_MatchesEncodedFormBodyAndSignature()
        {
            var body = new Dictionary<string, object>
            {
                ["symbol"] = "币安人生USDT",
                ["side"] = "BUY",
                ["type"] = "LIMIT",
                ["quantity"] = "10",
                ["price"] = "0.1234",
                ["timestamp"] = FixedNonce
            };

            var encoded = BinanceBaseRestApiClient.ToEncodedQueryString(body);
            Assert.AreEqual(
                $"symbol=%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT&side=BUY&type=LIMIT&quantity=10&price=0.1234&timestamp={FixedNonce}",
                encoded);
        }

        private sealed class CapturingSpotRestApiClient : BinanceSpotRestApiClient
        {
            private readonly long _nonce;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public CapturingSpotRestApiClient(string restApiUrl, string apiKey, string apiSecret, long nonce)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, apiKey, apiSecret, restApiUrl, null)
            {
                _nonce = nonce;
            }

            protected override long GetNonce() => _nonce;

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return new RestSharp.RestResponse
                {
                    StatusCode = HttpStatusCode.OK,
                    Content = "[]",
                    ResponseStatus = ResponseStatus.Completed
                };
            }
        }

        private sealed class CapturingFuturesRestApiClient : BinanceFuturesRestApiClient
        {
            private readonly long _nonce;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public CapturingFuturesRestApiClient(string restApiUrl, string apiKey, string apiSecret, long nonce)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, apiKey, apiSecret, restApiUrl, null)
            {
                _nonce = nonce;
            }

            protected override long GetNonce() => _nonce;

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return new RestSharp.RestResponse
                {
                    StatusCode = HttpStatusCode.OK,
                    Content = "[]",
                    ResponseStatus = ResponseStatus.Completed
                };
            }
        }
    }
}
