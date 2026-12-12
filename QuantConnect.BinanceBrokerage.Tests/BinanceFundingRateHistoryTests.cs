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
using System.Globalization;
using System.Net;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Interfaces;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Tests.Brokerages.Binance
{
    [TestFixture]
    public class BinanceFundingRateHistoryTests
    {
        private static readonly Symbol BtcPerp = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
        private static readonly Symbol BtcSpot = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
        private static readonly Symbol OkxPerp = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.OKX);

        private const string ProductionFuturesUrl = "https://fapi.binance.com";
        private const string TestnetFuturesUrl = "https://testnet.binancefuture.com";
        private const string PapiUrl = "https://papi.binance.com";
        private const string SpotUrl = "https://api.binance.com";

        [Test]
        public void BothBrokeragesImplementIFundingRateHistoryProvider()
        {
            using var futures = new BinanceFuturesBrokerage();
            using var pm = new BinancePortfolioMarginBrokerage();

            Assert.IsInstanceOf<IFundingRateHistoryProvider>(futures);
            Assert.IsInstanceOf<IFundingRateHistoryProvider>(pm);
        }

        [Test]
        public void GetFundingRateHistory_ParsesUtcAndDecimal_AndReturnsNewestFirst()
        {
            // Binance /fapi/v1/fundingRate returns ascending (oldest first)
            const long t1 = 1700006400000L; // 2023-11-15 00:00:00 UTC
            const long t2 = 1700035200000L; // 2023-11-15 08:00:00 UTC
            const long t3 = 1700064000000L; // 2023-11-15 16:00:00 UTC
            var json = "[" +
                       $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t1},\"fundingRate\":\"0.00010000\",\"markPrice\":\"36000.0\"}}," +
                       $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t2},\"fundingRate\":\"-0.00025500\",\"markPrice\":\"36100.0\"}}," +
                       $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t3},\"fundingRate\":\"0.00031250\",\"markPrice\":\"36200.0\"}}" +
                       "]";

            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok(json));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, 100);

            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.AreEqual(Method.GET, client.CapturedRequests[0].Method);
            Assert.AreEqual(
                $"{ProductionFuturesUrl}/fapi/v1/fundingRate?symbol=BTCUSDT&limit=100",
                ResolveUri(client.BaseUrl, client.CapturedRequests[0]));
            Assert.AreEqual(new Uri(ProductionFuturesUrl), client.BaseUrl);

            Assert.AreEqual(3, records.Count);
            // Strictly newest first
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(t3).UtcDateTime, records[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeKind.Utc, records[0].SettlementTimeUtc.Kind);
            Assert.AreEqual(0.00031250m, records[0].Rate);

            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(t2).UtcDateTime, records[1].SettlementTimeUtc);
            Assert.AreEqual(DateTimeKind.Utc, records[1].SettlementTimeUtc.Kind);
            Assert.AreEqual(-0.00025500m, records[1].Rate);

            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(t1).UtcDateTime, records[2].SettlementTimeUtc);
            Assert.AreEqual(DateTimeKind.Utc, records[2].SettlementTimeUtc.Kind);
            Assert.AreEqual(0.00010000m, records[2].Rate);
        }

        [TestCase(0, 1)]
        [TestCase(-10, 1)]
        [TestCase(100, 100)]
        [TestCase(1000, 1000)]
        [TestCase(2000, 1000)]
        public void GetFundingRateHistory_ClampsLimitToValidRange(int requestedLimit, int expectedLimit)
        {
            var client = new StubFuturesRestApiClient(TestnetFuturesUrl, _ => Ok("[]"));

            var records = client.GetFundingRateHistory("BTCUSDT", requestedLimit);

            Assert.IsEmpty(records);
            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.AreEqual(
                $"{TestnetFuturesUrl}/fapi/v1/fundingRate?symbol=BTCUSDT&limit={expectedLimit}",
                ResolveUri(client.BaseUrl, client.CapturedRequests[0]));
            Assert.AreEqual(new Uri(TestnetFuturesUrl), client.BaseUrl);
        }

        [Test]
        public void GetFundingRateHistory_NonPerpetualOrWrongMarketOrNull_ReturnsEmptyWithoutHttpCall()
        {
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok("[]"));
            using var brokerage = new StubFuturesBrokerage(client);

            Assert.IsEmpty(brokerage.GetFundingRateHistory(BtcSpot, 100));
            Assert.IsEmpty(brokerage.GetFundingRateHistory(OkxPerp, 100));
            Assert.IsEmpty(brokerage.GetFundingRateHistory(null, 100));

            Assert.AreEqual(0, client.CapturedRequests.Count);
        }

        [Test]
        public void GetFundingRateHistory_HttpErrorMalformedJsonOrException_ReturnsEmptyList()
        {
            var httpErrClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Error(HttpStatusCode.InternalServerError, "server error"));
            Assert.IsEmpty(httpErrClient.GetFundingRateHistory("BTCUSDT", 100));

            var badJsonClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok("{not-an-array"));
            Assert.IsEmpty(badJsonClient.GetFundingRateHistory("BTCUSDT", 100));

            var errorObjClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok("{\"code\":-1121,\"msg\":\"Invalid symbol.\"}"));
            Assert.IsEmpty(errorObjClient.GetFundingRateHistory("BTCUSDT", 100));

            var throwingClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => throw new InvalidOperationException("network down"));
            Assert.IsEmpty(throwingClient.GetFundingRateHistory("BTCUSDT", 100));
        }

        [Test]
        public void GetPremiumHistory_ParsesKlines_EnforcesStrictStartExclusiveEndInclusive_AndReturnsOldestFirst()
        {
            var startUtc = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 1, 1, 0, 3, 0, DateTimeKind.Utc);

            var tBefore = ToMs(startUtc.AddMinutes(-1));
            var tStart = ToMs(startUtc);
            var t1 = ToMs(startUtc.AddMinutes(1));
            var t2 = ToMs(startUtc.AddMinutes(2));
            var tEnd = ToMs(endUtc);
            var tAfter = ToMs(endUtc.AddMinutes(1));

            // Intentionally include out-of-range boundaries (before, ==start, >end) and unsorted inner rows
            var json = "[" +
                       PremiumKlineRow(tBefore, "-0.00010") + "," +
                       PremiumKlineRow(tStart, "-0.00020") + "," +
                       PremiumKlineRow(t2, "0.00035") + "," +
                       PremiumKlineRow(t1, "-0.00043659") + "," +
                       PremiumKlineRow(tEnd, "0.00050") + "," +
                       PremiumKlineRow(tAfter, "0.00099") +
                       "]";

            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok(json));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetPremiumHistory(BtcPerp, startUtc, endUtc);

            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.AreEqual(Method.GET, client.CapturedRequests[0].Method);
            Assert.AreEqual(
                $"{ProductionFuturesUrl}/fapi/v1/premiumIndexKlines?symbol=BTCUSDT&interval=1m&startTime={tStart + 1}&endTime={tEnd}&limit=1500",
                ResolveUri(client.BaseUrl, client.CapturedRequests[0]));

            // Strictly (startUtc, endUtc], oldest first
            Assert.AreEqual(3, records.Count);

            Assert.AreEqual(startUtc.AddMinutes(1), records[0].TimestampUtc);
            Assert.AreEqual(DateTimeKind.Utc, records[0].TimestampUtc.Kind);
            Assert.AreEqual(-0.00043659m, records[0].Premium);

            Assert.AreEqual(startUtc.AddMinutes(2), records[1].TimestampUtc);
            Assert.AreEqual(0.00035m, records[1].Premium);

            Assert.AreEqual(endUtc, records[2].TimestampUtc);
            Assert.AreEqual(0.00050m, records[2].Premium);
        }

        [Test]
        public void GetPremiumHistory_PaginatesAcrossMultiplePages_AdvancesBy60s_AndReturnsOldestFirst()
        {
            var startUtc = new DateTime(2026, 2, 1, 10, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 2, 1, 10, 5, 0, DateTimeKind.Utc);

            var t1 = ToMs(startUtc.AddMinutes(1));
            var t2 = ToMs(startUtc.AddMinutes(2));
            var t3 = ToMs(startUtc.AddMinutes(3));
            var t4 = ToMs(startUtc.AddMinutes(4));
            var t5 = ToMs(startUtc.AddMinutes(5));
            var endMs = ToMs(endUtc);

            var pageCall = 0;
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
            {
                pageCall++;
                return pageCall switch
                {
                    1 => Ok("[" + PremiumKlineRow(t1, "0.0001") + "," + PremiumKlineRow(t2, "0.0002") + "]"),
                    2 => Ok("[" + PremiumKlineRow(t3, "0.0003") + "," + PremiumKlineRow(t4, "0.0004") + "]"),
                    3 => Ok("[" + PremiumKlineRow(t5, "0.0005") + "]"),
                    _ => Ok("[]")
                };
            });

            var records = client.GetPremiumHistory("BTCUSDT", startUtc, endUtc);

            Assert.AreEqual(3, client.CapturedRequests.Count);
            Assert.AreEqual($"{ProductionFuturesUrl}/fapi/v1/premiumIndexKlines?symbol=BTCUSDT&interval=1m&startTime={ToMs(startUtc) + 1}&endTime={endMs}&limit=1500", ResolveUri(client.BaseUrl, client.CapturedRequests[0]));
            Assert.AreEqual($"{ProductionFuturesUrl}/fapi/v1/premiumIndexKlines?symbol=BTCUSDT&interval=1m&startTime={t2 + 60_000}&endTime={endMs}&limit=1500", ResolveUri(client.BaseUrl, client.CapturedRequests[1]));
            Assert.AreEqual($"{ProductionFuturesUrl}/fapi/v1/premiumIndexKlines?symbol=BTCUSDT&interval=1m&startTime={t4 + 60_000}&endTime={endMs}&limit=1500", ResolveUri(client.BaseUrl, client.CapturedRequests[2]));

            Assert.AreEqual(5, records.Count);
            for (var i = 0; i < 5; i++)
            {
                Assert.AreEqual(startUtc.AddMinutes(i + 1), records[i].TimestampUtc);
                Assert.AreEqual((i + 1) * 0.0001m, records[i].Premium);
            }
        }

        [Test]
        public void GetPremiumHistory_StagnantPaginationTimestamp_BreaksWithoutInfiniteLoop()
        {
            var startUtc = new DateTime(2026, 2, 1, 10, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 2, 1, 10, 10, 0, DateTimeKind.Utc);
            var t1 = ToMs(startUtc.AddMinutes(1));

            // Always returns the exact same bar regardless of startTime
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok("[" + PremiumKlineRow(t1, "0.0001") + "]"));

            var records = client.GetPremiumHistory("BTCUSDT", startUtc, endUtc);

            Assert.AreEqual(2, client.CapturedRequests.Count, "second page sees nextStartMs <= curStartMs and stops");
            Assert.AreEqual(1, records.Count);
            Assert.AreEqual(startUtc.AddMinutes(1), records[0].TimestampUtc);
        }

        [Test]
        public void GetPremiumHistory_InvalidRangeOrNonPerpetualOrError_ReturnsEmpty()
        {
            var t = new DateTime(2026, 2, 1, 10, 0, 0, DateTimeKind.Utc);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok("[]"));
            using var brokerage = new StubFuturesBrokerage(client);

            Assert.IsEmpty(brokerage.GetPremiumHistory(BtcPerp, t, t));
            Assert.IsEmpty(brokerage.GetPremiumHistory(BtcPerp, t.AddMinutes(5), t));
            Assert.IsEmpty(brokerage.GetPremiumHistory(BtcSpot, t, t.AddMinutes(5)));
            Assert.AreEqual(0, client.CapturedRequests.Count);

            var errorClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Error(HttpStatusCode.BadGateway, "bad gateway"));
            Assert.IsEmpty(errorClient.GetPremiumHistory("BTCUSDT", t, t.AddMinutes(5)));

            var throwingClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => throw new TimeoutException("timeout"));
            Assert.IsEmpty(throwingClient.GetPremiumHistory("BTCUSDT", t, t.AddMinutes(5)));
        }

        [Test]
        public void PortfolioMargin_RoutesFundingAndPremiumRequestsToPublicFuturesHost_NeverPapi()
        {
            const string customFuturesHost = "https://custom-fapi.binance.com";
            var startUtc = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc);
            var endUtc = new DateTime(2026, 3, 1, 0, 2, 0, DateTimeKind.Utc);
            var t1 = ToMs(startUtc.AddMinutes(1));
            var t2 = ToMs(endUtc);

            var fundingJson = "[" +
                              $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t1},\"fundingRate\":\"0.0001\"}}," +
                              $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t2},\"fundingRate\":\"0.0002\"}}" +
                              "]";
            var premiumJson = "[" +
                              PremiumKlineRow(t1, "-0.00015") + "," +
                              PremiumKlineRow(t2, "0.00025") +
                              "]";

            var pmClient = new StubPortfolioMarginRestApiClient(PapiUrl, SpotUrl, customFuturesHost, req =>
            {
                if (req.Resource.Contains("/fundingRate"))
                {
                    return Ok(fundingJson);
                }

                if (req.Resource.Contains("/premiumIndexKlines"))
                {
                    return Ok(premiumJson);
                }

                return Error(HttpStatusCode.NotFound, "unexpected endpoint");
            });

            using var brokerage = new StubPortfolioMarginBrokerage(pmClient);

            // Spot symbol on PM brokerage must return empty without hitting any endpoint
            Assert.IsEmpty(brokerage.GetFundingRateHistory(BtcSpot, 50));
            Assert.IsEmpty(brokerage.GetPremiumHistory(BtcSpot, startUtc, endUtc));
            Assert.AreEqual(0, pmClient.CapturedRequests.Count);

            // Perp symbol must route to customFuturesHost/fapi/v1/..., never papi.binance.com or /papi/v1
            var funding = brokerage.GetFundingRateHistory(BtcPerp, 50);
            var premium = brokerage.GetPremiumHistory(BtcPerp, startUtc, endUtc);

            Assert.AreEqual(new Uri(PapiUrl), pmClient.BaseUrl, "client base URL stays papi for private trading calls");
            Assert.AreEqual(2, pmClient.CapturedRequests.Count);

            var fundingUri = ResolveUri(pmClient.BaseUrl, pmClient.CapturedRequests[0]);
            var premiumUri = ResolveUri(pmClient.BaseUrl, pmClient.CapturedRequests[1]);

            StringAssert.StartsWith($"{customFuturesHost}/fapi/v1/fundingRate?", fundingUri);
            StringAssert.DoesNotContain("papi.binance.com", fundingUri);
            StringAssert.DoesNotContain("/papi/", fundingUri);
            Assert.AreEqual($"{customFuturesHost}/fapi/v1/fundingRate?symbol=BTCUSDT&limit=50", fundingUri);

            StringAssert.StartsWith($"{customFuturesHost}/fapi/v1/premiumIndexKlines?", premiumUri);
            StringAssert.DoesNotContain("papi.binance.com", premiumUri);
            StringAssert.DoesNotContain("/papi/", premiumUri);
            Assert.AreEqual(
                $"{customFuturesHost}/fapi/v1/premiumIndexKlines?symbol=BTCUSDT&interval=1m&startTime={ToMs(startUtc) + 1}&endTime={t2}&limit=1500",
                premiumUri);

            Assert.AreEqual(2, funding.Count);
            Assert.AreEqual(0.0002m, funding[0].Rate);
            Assert.AreEqual(0.0001m, funding[1].Rate);

            Assert.AreEqual(2, premium.Count);
            Assert.AreEqual(-0.00015m, premium[0].Premium);
            Assert.AreEqual(0.00025m, premium[1].Premium);
        }

        [Test]
        public void PortfolioMargin_DefaultFuturesHost_UsesFapiBinanceCom()
        {
            var pmClient = new StubPortfolioMarginRestApiClient(PapiUrl, SpotUrl, "https://fapi.binance.com/", _ => Ok("[]"));

            pmClient.GetFundingRateHistory("ETHUSDT", 20);

            Assert.AreEqual(1, pmClient.CapturedRequests.Count);
            Assert.AreEqual(
                "https://fapi.binance.com/fapi/v1/fundingRate?symbol=ETHUSDT&limit=20",
                ResolveUri(pmClient.BaseUrl, pmClient.CapturedRequests[0]));
        }

        [Test]
        public void FuturesBrokerage_PreservesConfiguredTestnetRestUrl_ForPublicFundingClient()
        {
            using var brokerage = new PublicClientProbeFuturesBrokerage(TestnetFuturesUrl);
            var client = brokerage.ExposePublicApiClient();

            Assert.IsInstanceOf<BinanceFuturesRestApiClient>(client);
            Assert.AreEqual(new Uri(TestnetFuturesUrl), client.BaseUrl);
        }

        private sealed class PublicClientProbeFuturesBrokerage : BinanceFuturesBrokerage
        {
            public PublicClientProbeFuturesBrokerage(string restApiUrl)
                : base("k", "s", restApiUrl, "wss://fstream.binancefuture.com/private/ws", null, null, null)
            {
            }

            public BinanceBaseRestApiClient ExposePublicApiClient() => GetPublicApiClient();
        }

        private static long ToMs(DateTime utc) => new DateTimeOffset(utc).ToUnixTimeMilliseconds();

        private static string ResolveUri(Uri baseUrl, IRestRequest request) =>
            new RestClient(baseUrl).BuildUri(request).AbsoluteUri;

        private static string PremiumKlineRow(long openTimeMs, string close) =>
            $"[{openTimeMs},\"0.0000\",\"0.0010\",\"-0.0010\",\"{close}\",\"0\",{openTimeMs + 59_999},\"0\",0,\"0\",\"0\",\"0\"]";

        private static IRestResponse Ok(string content) => new RestSharp.RestResponse
        {
            StatusCode = HttpStatusCode.OK,
            Content = content,
            ResponseStatus = ResponseStatus.Completed
        };

        private static IRestResponse Error(HttpStatusCode statusCode, string description) => new RestSharp.RestResponse
        {
            StatusCode = statusCode,
            StatusDescription = description,
            Content = string.Empty,
            ResponseStatus = ResponseStatus.Completed
        };

        private sealed class StubFuturesRestApiClient : BinanceFuturesRestApiClient
        {
            private readonly Func<IRestRequest, IRestResponse> _handler;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public StubFuturesRestApiClient(string restApiUrl, Func<IRestRequest, IRestResponse> handler)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", restApiUrl, null)
            {
                _handler = handler;
            }

            protected override IRestResponse ExecuteRestRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return _handler(request);
            }
        }

        private sealed class StubFuturesBrokerage : BinanceFuturesBrokerage
        {
            private readonly BinanceFuturesRestApiClient _client;

            public StubFuturesBrokerage(BinanceFuturesRestApiClient client)
            {
                _client = client;
            }

            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _client;
        }

        private sealed class StubPortfolioMarginRestApiClient : BinancePortfolioMarginRestApiClient
        {
            private readonly Func<IRestRequest, IRestResponse> _handler;
            public List<IRestRequest> CapturedRequests { get; } = new();

            public StubPortfolioMarginRestApiClient(string papiUrl, string spotApiUrl, string futuresApiUrl, Func<IRestRequest, IRestResponse> handler)
                : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", papiUrl, spotApiUrl, futuresApiUrl, null)
            {
                _handler = handler;
            }

            protected override IRestResponse ExecuteRestRequest(IRestRequest request)
            {
                CapturedRequests.Add(request);
                return _handler(request);
            }
        }

        private sealed class StubPortfolioMarginBrokerage : BinancePortfolioMarginBrokerage
        {
            private readonly BinancePortfolioMarginRestApiClient _client;

            public StubPortfolioMarginBrokerage(BinancePortfolioMarginRestApiClient client)
            {
                _client = client;
            }

            protected override BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
                string restApiUrl, string apiKey, string apiSecret, RateGate rateGate) => _client;
        }
    }
}
