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
using System.Text;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Verifies explicit futures leverage configuration (<c>5x</c> default, once per symbol, signed
    /// after rate-limit with <c>recvWindow=10000</c> and RFC 3986 encoding) across UM Futures,
    /// Coin-M Futures, Portfolio Margin, Spot, and Cross Margin REST clients.
    /// </summary>
    [TestFixture]
    public class BinanceFuturesLeverageTests
    {
        private const string TestApiKey = "test-api-key";
        private const string TestApiSecret = "test-api-secret-for-leverage-verification";
        private const string FuturesBaseUrl = "https://testnet.binancefuture.com";
        private const string CoinFuturesBaseUrl = "https://dapi.binance.com";
        private const string SpotBaseUrl = "https://demo-api.binance.com";
        private const string PmBaseUrl = "https://papi.binance.com";

        private static readonly Symbol MegaFuture = Symbol.Create("MEGAUSDT", SecurityType.CryptoFuture, Market.Binance);
        private static readonly Symbol BtcSpot = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
        private static readonly Symbol BtcFuture = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
        private static readonly Symbol CoinFuture = Symbol.Create("BTCUSD", SecurityType.CryptoFuture, Market.Binance);

        [Test]
        public void UmFutures_FirstOrderSetsLeverageSignedAfterRateLimit_SecondOrderUsesCache()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                Ok("{\"leverage\":5,\"maxNotionalValue\":\"1000000\",\"symbol\":\"MEGAUSDT\"}"),
                Ok("{\"orderId\":\"1001\",\"symbol\":\"MEGAUSDT\",\"status\":\"NEW\"}"),
                Ok("{\"orderId\":\"1002\",\"symbol\":\"MEGAUSDT\",\"status\":\"NEW\"}")
            });

            var client = new RecordingUmFuturesClient(responses, initialNonce: 1765700001000L);
            var order1 = new LimitOrder(MegaFuture, -10m, 0.5m, DateTime.UtcNow);
            var order2 = new LimitOrder(MegaFuture, -5m, 0.5m, DateTime.UtcNow);

            Assert.IsTrue(client.PlaceOrder(order1));
            Assert.IsTrue(client.PlaceOrder(order2));

            Assert.AreEqual(3, client.Requests.Count, "Expected leverage + order1 + order2 (cached leverage on order2)");
            Assert.AreEqual(Method.POST, client.Requests[0].Method);
            Assert.AreEqual("/fapi/v1/leverage", client.Requests[0].Resource);
            Assert.AreEqual("/fapi/v1/order", client.Requests[1].Resource);
            Assert.AreEqual("/fapi/v1/order", client.Requests[2].Resource);

            CollectionAssert.AreEqual(
                new[]
                {
                    "rate-limit", "get-nonce:1765700001001", "execute:/fapi/v1/leverage",
                    "rate-limit", "get-nonce:1765700001002", "execute:/fapi/v1/order",
                    "rate-limit", "get-nonce:1765700001003", "execute:/fapi/v1/order"
                },
                client.Events,
                "Leverage POST must be signed strictly AFTER WaitForRestRateLimit()");

            AssertSignedBody(
                client.Requests[0],
                expectedPrefix: "symbol=MEGAUSDT&leverage=5&recvWindow=10000&timestamp=1765700001001");
        }

        [Test]
        public void CoinFutures_UsesDapiLeverageEndpointOncePerSymbol()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                Ok("{\"leverage\":5,\"symbol\":\"BTCUSD_PERP\"}"),
                Ok("{\"orderId\":\"2001\",\"symbol\":\"BTCUSD_PERP\",\"status\":\"NEW\"}"),
                Ok("{\"orderId\":\"2002\",\"symbol\":\"BTCUSD_PERP\",\"status\":\"NEW\"}")
            });

            var client = new RecordingCoinFuturesClient(responses, initialNonce: 1765700002000L);
            var order1 = new LimitOrder(CoinFuture, -1m, 80000m, DateTime.UtcNow);
            var order2 = new LimitOrder(CoinFuture, -1m, 80000m, DateTime.UtcNow);

            Assert.IsTrue(client.PlaceOrder(order1));
            Assert.IsTrue(client.PlaceOrder(order2));

            Assert.AreEqual(3, client.Requests.Count);
            Assert.AreEqual("/dapi/v1/leverage", client.Requests[0].Resource);
            Assert.AreEqual("/dapi/v1/order", client.Requests[1].Resource);
            Assert.AreEqual("/dapi/v1/order", client.Requests[2].Resource);

            AssertSignedBody(
                client.Requests[0],
                expectedPrefix: "symbol=BTCUSD_PERP&leverage=5&recvWindow=10000&timestamp=1765700002001");
        }

        [Test]
        public void UmFutures_NonAsciiSymbol_IsPercentEncodedConsistentlyInBodyAndHmacSignature()
        {
            const string nonAsciiSymbol = "币安人生USDT";
            var encodedSymbol = Uri.EscapeDataString(nonAsciiSymbol);
            var symbol = Symbol.Create(nonAsciiSymbol, SecurityType.CryptoFuture, Market.Binance);

            var responses = new Queue<IRestResponse>(new[]
            {
                Ok("{\"leverage\":5}"),
                Ok("{\"orderId\":\"3001\",\"status\":\"NEW\"}")
            });

            var client = new RecordingUmFuturesClient(responses, initialNonce: 1765700003000L);
            var order = new LimitOrder(symbol, -10m, 1.25m, DateTime.UtcNow);

            Assert.IsTrue(client.PlaceOrder(order));

            Assert.AreEqual(2, client.Requests.Count);
            Assert.AreEqual("/fapi/v1/leverage", client.Requests[0].Resource);
            AssertSignedBody(
                client.Requests[0],
                expectedPrefix: $"symbol={encodedSymbol}&leverage=5&recvWindow=10000&timestamp=1765700003001");
        }

        [Test]
        public void UmFutures_ReduceOnlyOrderAndDisabledLeverage_SkipLeverageEndpoint()
        {
            // Case 1: ReduceOnly via built-in properties and custom ReduceOnly properties
            var responses1 = new Queue<IRestResponse>(new[]
            {
                Ok("{\"orderId\":\"4001\",\"status\":\"NEW\"}"),
                Ok("{\"orderId\":\"4002\",\"status\":\"NEW\"}")
            });
            var client1 = new RecordingUmFuturesClient(responses1, initialNonce: 1765700004000L);
            var reduceOnlyOrder1 = new LimitOrder(MegaFuture, 10m, 0.5m, DateTime.UtcNow, properties: new BybitOrderProperties { ReduceOnly = true });
            var reduceOnlyOrder2 = new LimitOrder(MegaFuture, 10m, 0.5m, DateTime.UtcNow, properties: new CustomReduceOnlyOrderProperties { ReduceOnly = true });

            Assert.IsTrue(client1.PlaceOrder(reduceOnlyOrder1));
            Assert.IsTrue(client1.PlaceOrder(reduceOnlyOrder2));
            Assert.AreEqual(2, client1.Requests.Count);
            Assert.IsTrue(client1.Requests.All(r => r.Resource == "/fapi/v1/order"),
                "ReduceOnly orders must skip /leverage");

            // Case 2: DefaultFuturesLeverage = 0 disables leverage configuration
            var responses2 = new Queue<IRestResponse>(new[]
            {
                Ok("{\"orderId\":\"4003\",\"status\":\"NEW\"}")
            });
            var client2 = new RecordingUmFuturesClient(responses2, initialNonce: 1765700004500L)
            {
                DefaultFuturesLeverage = 0
            };
            Assert.IsTrue(client2.PlaceOrder(new LimitOrder(MegaFuture, -10m, 0.5m, DateTime.UtcNow)));
            Assert.AreEqual(1, client2.Requests.Count);
            Assert.AreEqual("/fapi/v1/order", client2.Requests[0].Resource);
        }

        [Test]
        public void UmFutures_Error4028_CachesSkipAndStillPlacesOrderWithoutThrowing()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                new RestResponse
                {
                    StatusCode = HttpStatusCode.BadRequest,
                    Content = "{\"code\":-4028,\"msg\":\"Leverage 5 is not valid\"}",
                    ResponseStatus = ResponseStatus.Completed
                },
                Ok("{\"orderId\":\"5001\",\"status\":\"NEW\"}"),
                Ok("{\"orderId\":\"5002\",\"status\":\"NEW\"}")
            });

            var warnings = new List<BrokerageMessageEvent>();
            var client = new RecordingUmFuturesClient(responses, initialNonce: 1765700005000L);
            client.Message += (_, e) => warnings.Add(e);

            Assert.IsTrue(client.PlaceOrder(new LimitOrder(MegaFuture, -10m, 0.5m, DateTime.UtcNow)));
            Assert.IsTrue(client.PlaceOrder(new LimitOrder(MegaFuture, -5m, 0.5m, DateTime.UtcNow)));

            Assert.AreEqual(3, client.Requests.Count,
                "-4028 must cache skip sentinel so second order does not spam /leverage");
            Assert.AreEqual("/fapi/v1/leverage", client.Requests[0].Resource);
            Assert.AreEqual("/fapi/v1/order", client.Requests[1].Resource);
            Assert.AreEqual("/fapi/v1/order", client.Requests[2].Resource);
            Assert.IsTrue(warnings.Any(w => w.Type == BrokerageMessageType.Warning && w.Code == "-4028"));
        }

        [Test]
        public void UmFutures_TransientErrorOrException_DoesNotCacheAndRetriesOnNextOrder()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                // Order 1: leverage HTTP 500 -> warn, do not cache, still place order 1
                new RestResponse { StatusCode = HttpStatusCode.InternalServerError, Content = "internal error" },
                Ok("{\"orderId\":\"6001\",\"status\":\"NEW\"}"),
                // Order 2: leverage succeeds -> cached, place order 2
                Ok("{\"leverage\":5,\"symbol\":\"MEGAUSDT\"}"),
                Ok("{\"orderId\":\"6002\",\"status\":\"NEW\"}"),
                // Order 3: cached -> only place order 3
                Ok("{\"orderId\":\"6003\",\"status\":\"NEW\"}")
            });

            var warnings = new List<BrokerageMessageEvent>();
            var client = new RecordingUmFuturesClient(responses, initialNonce: 1765700006000L);
            client.Message += (_, e) => warnings.Add(e);

            Assert.IsTrue(client.PlaceOrder(new LimitOrder(MegaFuture, -10m, 0.5m, DateTime.UtcNow)));
            Assert.IsTrue(client.PlaceOrder(new LimitOrder(MegaFuture, -5m, 0.5m, DateTime.UtcNow)));
            Assert.IsTrue(client.PlaceOrder(new LimitOrder(MegaFuture, -5m, 0.5m, DateTime.UtcNow)));

            CollectionAssert.AreEqual(
                new[]
                {
                    "/fapi/v1/leverage",
                    "/fapi/v1/order",
                    "/fapi/v1/leverage",
                    "/fapi/v1/order",
                    "/fapi/v1/order"
                },
                client.Requests.Select(r => r.Resource).ToArray());
            Assert.IsTrue(warnings.Any(w => w.Type == BrokerageMessageType.Warning));
        }

        [Test]
        public void SpotAndCrossMargin_NeverCallLeverage()
        {
            var spotClient = new RecordingSpotClient(new Queue<IRestResponse>(new[]
            {
                Ok("{\"orderId\":\"7001\",\"status\":\"NEW\"}")
            }));
            Assert.IsTrue(spotClient.PlaceOrder(new LimitOrder(BtcSpot, 0.01m, 50000m, DateTime.UtcNow)));
            Assert.AreEqual(1, spotClient.Requests.Count);
            Assert.AreEqual("/api/v3/order", spotClient.Requests[0].Resource);

            var marginClient = new RecordingCrossMarginClient(new Queue<IRestResponse>(new[]
            {
                Ok("{\"orderId\":\"7002\",\"status\":\"NEW\"}")
            }));
            Assert.IsTrue(marginClient.PlaceOrder(new LimitOrder(BtcSpot, 0.01m, 50000m, DateTime.UtcNow)));
            Assert.AreEqual(1, marginClient.Requests.Count);
            Assert.AreEqual("/sapi/v1/margin/order", marginClient.Requests[0].Resource);
        }

        [Test]
        public void PortfolioMargin_CallsPapiUmLeverageForCryptoFutureOnly_NeverForSpotMargin()
        {
            var responses = new Queue<IRestResponse>(new[]
            {
                // Spot Margin order -> NO leverage call!
                Ok("{\"orderId\":\"8001\",\"status\":\"NEW\"}"),
                // First UM Futures order -> POST /papi/v1/um/leverage then POST /papi/v1/um/order
                Ok("{\"leverage\":5,\"symbol\":\"BTCUSDT\"}"),
                Ok("{\"orderId\":\"8002\",\"status\":\"NEW\"}"),
                // Second UM Futures order -> cached, only POST /papi/v1/um/order
                Ok("{\"orderId\":\"8003\",\"status\":\"NEW\"}")
            });

            var client = new RecordingPortfolioMarginClient(responses, initialNonce: 1765700008000L);

            Assert.IsTrue(client.PlaceOrder(new LimitOrder(BtcSpot, 0.01m, 50000m, DateTime.UtcNow)));
            Assert.IsTrue(client.PlaceOrder(new LimitOrder(BtcFuture, -0.01m, 50000m, DateTime.UtcNow)));
            Assert.IsTrue(client.PlaceOrder(new LimitOrder(BtcFuture, -0.01m, 50000m, DateTime.UtcNow)));

            CollectionAssert.AreEqual(
                new[]
                {
                    "/papi/v1/margin/order",
                    "/papi/v1/um/leverage",
                    "/papi/v1/um/order",
                    "/papi/v1/um/order"
                },
                client.Requests.Select(r => r.Resource).ToArray());

            AssertSignedBody(
                client.Requests[1],
                expectedPrefix: "symbol=BTCUSDT&leverage=5&recvWindow=10000&timestamp=1765700008002");
        }

        private static void AssertSignedBody(CapturedRequest captured, string expectedPrefix)
        {
            Assert.AreEqual(TestApiKey, captured.ApiKeyHeader);
            Assert.IsNotNull(captured.BodyText);

            const string sigMarker = "&signature=";
            var sigIndex = captured.BodyText.LastIndexOf(sigMarker, StringComparison.Ordinal);
            Assert.Greater(sigIndex, 0, $"expected '{sigMarker}' in body '{captured.BodyText}'");

            var unsignedPayload = captured.BodyText.Substring(0, sigIndex);
            var signature = captured.BodyText.Substring(sigIndex + sigMarker.Length);

            Assert.AreEqual(expectedPrefix, unsignedPayload);
            Assert.AreEqual(
                BinanceExtensions.GetAuthenticationToken(TestApiSecret, unsignedPayload),
                signature,
                $"HMAC signature mismatch for '{unsignedPayload}'");
        }

        private static IRestResponse Ok(string content) => new RestResponse
        {
            StatusCode = HttpStatusCode.OK,
            Content = content,
            ResponseStatus = ResponseStatus.Completed
        };

        private static CapturedRequest Capture(string keyHeader, IRestRequest request)
        {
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

            return new CapturedRequest(request.Method, request.Resource, bodyText, header);
        }

        private sealed record CapturedRequest(Method Method, string Resource, string BodyText, string ApiKeyHeader);

        private sealed class PassthroughSymbolMapper : ISymbolMapper
        {
            public string GetBrokerageSymbol(Symbol symbol) =>
                symbol.Value == "BTCUSD" && symbol.SecurityType == SecurityType.CryptoFuture
                    ? "BTCUSD_PERP"
                    : symbol.Value;

            public Symbol GetLeanSymbol(string brokerageSymbol, SecurityType securityType, string market,
                DateTime expirationDate = default, decimal strike = 0, OptionRight optionRight = 0) =>
                Symbol.Create(brokerageSymbol, securityType, market);
        }

        private sealed class CustomReduceOnlyOrderProperties : OrderProperties
        {
            public bool ReduceOnly { get; set; }
        }

        private sealed class RecordingUmFuturesClient : BinanceFuturesRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            private long _nonce;

            public List<string> Events { get; } = new();
            public List<CapturedRequest> Requests { get; } = new();

            public RecordingUmFuturesClient(Queue<IRestResponse> responses, long initialNonce)
                : base(new PassthroughSymbolMapper(), null, TestApiKey, TestApiSecret, FuturesBaseUrl, null)
            {
                _responses = responses;
                _nonce = initialNonce;
            }

            protected override void WaitForRestRateLimit() => Events.Add("rate-limit");

            protected override long GetNonce()
            {
                _nonce++;
                Events.Add($"get-nonce:{_nonce}");
                return _nonce;
            }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                Events.Add($"execute:{request.Resource}");
                Requests.Add(Capture(KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class RecordingCoinFuturesClient : BinanceCoinFuturesRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            private long _nonce;

            public List<CapturedRequest> Requests { get; } = new();

            public RecordingCoinFuturesClient(Queue<IRestResponse> responses, long initialNonce)
                : base(new PassthroughSymbolMapper(), null, TestApiKey, TestApiSecret, CoinFuturesBaseUrl, null)
            {
                _responses = responses;
                _nonce = initialNonce;
            }

            protected override void WaitForRestRateLimit() { }
            protected override long GetNonce() => ++_nonce;

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                Requests.Add(Capture(KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class RecordingSpotClient : BinanceGlobalSpotRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            public List<CapturedRequest> Requests { get; } = new();

            public RecordingSpotClient(Queue<IRestResponse> responses)
                : base(new PassthroughSymbolMapper(), null, TestApiKey, TestApiSecret, SpotBaseUrl, null)
            {
                _responses = responses;
            }

            protected override void WaitForRestRateLimit() { }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                Requests.Add(Capture(KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class RecordingCrossMarginClient : BinanceCrossMarginRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            public List<CapturedRequest> Requests { get; } = new();

            public RecordingCrossMarginClient(Queue<IRestResponse> responses)
                : base(new PassthroughSymbolMapper(), null, TestApiKey, TestApiSecret, SpotBaseUrl, null)
            {
                _responses = responses;
            }

            protected override void WaitForRestRateLimit() { }

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                Requests.Add(Capture(KeyHeader, request));
                return _responses.Dequeue();
            }
        }

        private sealed class RecordingPortfolioMarginClient : BinancePortfolioMarginRestApiClient
        {
            private readonly Queue<IRestResponse> _responses;
            private long _nonce;

            public List<CapturedRequest> Requests { get; } = new();

            public RecordingPortfolioMarginClient(Queue<IRestResponse> responses, long initialNonce)
                : base(new PassthroughSymbolMapper(), null, TestApiKey, TestApiSecret, PmBaseUrl, SpotBaseUrl, FuturesBaseUrl, null)
            {
                _responses = responses;
                _nonce = initialNonce;
            }

            protected override void WaitForRestRateLimit() { }
            protected override long GetNonce() => ++_nonce;

            protected override IRestResponse ExecuteRestClientRequest(IRestRequest request)
            {
                Requests.Add(Capture(KeyHeader, request));
                return _responses.Dequeue();
            }
        }
    }
}
