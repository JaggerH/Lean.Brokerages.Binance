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
        [TestCase(1000, 100)]
        [TestCase(2000, 100)]
        public void GetFundingRateHistory_ClampsLimitToValidRange(int requestedLimit, int expectedFirstPageLimit)
        {
            var client = new StubFuturesRestApiClient(TestnetFuturesUrl, _ => Ok("[]"));

            var records = client.GetFundingRateHistory("BTCUSDT", requestedLimit);

            Assert.IsEmpty(records);
            Assert.AreEqual(1, client.CapturedRequests.Count);
            Assert.AreEqual(
                $"{TestnetFuturesUrl}/fapi/v1/fundingRate?symbol=BTCUSDT&limit={expectedFirstPageLimit}",
                ResolveUri(client.BaseUrl, client.CapturedRequests[0]));
            Assert.AreEqual(new Uri(TestnetFuturesUrl), client.BaseUrl);
        }

        [TestCase(8)]
        [TestCase(1)]
        public void GetFundingRateHistory_Limit384_PaginatesWithLimit100AndNoEndTime(int intervalHours)
        {
            const int totalRecords = 500;
            const int requestedLimit = 384;
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            var stepMs = intervalHours * 3_600_000L;
            var history = new List<(long TimeMs, decimal Rate)>(totalRecords);
            for (var i = 0; i < totalRecords; i++)
            {
                // Include realistic Binance +0..3ms settlement jitter
                history.Add((startMs + i * stepMs + (i % 4), (i + 1) * 0.000001m));
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, requestedLimit);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.Greater(client.CapturedRequests.Count, 1);
            Assert.AreEqual(requestedLimit, records.Count);

            // Verify exact 384 most recent records, deduplicated and strictly newest-first
            for (var i = 0; i < requestedLimit; i++)
            {
                var expected = history[totalRecords - 1 - i];
                Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(expected.TimeMs).UtcDateTime, records[i].SettlementTimeUtc);
                Assert.AreEqual(expected.Rate, records[i].Rate);
                if (i > 0)
                {
                    Assert.Less(records[i].SettlementTimeUtc, records[i - 1].SettlementTimeUtc);
                }
            }
        }

        [Test]
        public void GetFundingRateHistory_LimitAtOrBelow100OrShortHistory_UsesSingleHttpCall()
        {
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            const long eightHoursMs = 8L * 3_600_000L;

            // Case 1: limit=100 against deep history -> exactly 1 HTTP request
            var deepHistory = new List<(long TimeMs, decimal Rate)>(300);
            for (var i = 0; i < 300; i++)
            {
                deepHistory.Add((startMs + i * eightHoursMs, (i + 1) * 0.00001m));
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var deepClient = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, deepHistory));
            var deepRecords = deepClient.GetFundingRateHistory("BTCUSDT", 100);

            AssertAllRequestsRespectMainnetWaf(deepClient.BaseUrl, deepClient.CapturedRequests);
            Assert.AreEqual(1, deepClient.CapturedRequests.Count);
            Assert.AreEqual(100, deepRecords.Count);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(deepHistory[^1].TimeMs).UtcDateTime, deepRecords[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(deepHistory[^100].TimeMs).UtcDateTime, deepRecords[^1].SettlementTimeUtc);

            // Case 2: newly-listed symbol with < 100 records when caller asks for 384 -> exactly 1 HTTP request
            var shortHistory = new List<(long TimeMs, decimal Rate)>(42);
            for (var i = 0; i < 42; i++)
            {
                shortHistory.Add((startMs + i * eightHoursMs, (i + 1) * 0.00002m));
            }

            var shortClient = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, shortHistory));
            var shortRecords = shortClient.GetFundingRateHistory("NEWUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(shortClient.BaseUrl, shortClient.CapturedRequests);
            Assert.AreEqual(1, shortClient.CapturedRequests.Count);
            Assert.AreEqual(42, shortRecords.Count);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(shortHistory[^1].TimeMs).UtcDateTime, shortRecords[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(shortHistory[0].TimeMs).UtcDateTime, shortRecords[^1].SettlementTimeUtc);

            // Case 3: mid-age symbol with 150 records when caller asks for 384 -> bridges and stops WITHOUT redundant Wave 2
            var midHistory = new List<(long TimeMs, decimal Rate)>(150);
            for (var i = 0; i < 150; i++)
            {
                midHistory.Add((startMs + i * eightHoursMs, (i + 1) * 0.00003m));
            }

            var midClient = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, midHistory));
            var midRecords = midClient.GetFundingRateHistory("MIDUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(midClient.BaseUrl, midClient.CapturedRequests);
            Assert.AreEqual(2, midClient.CapturedRequests.Count, "must not fire a redundant Wave 2 once listing start is confirmed");
            Assert.AreEqual(150, midRecords.Count);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(midHistory[^1].TimeMs).UtcDateTime, midRecords[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(midHistory[0].TimeMs).UtcDateTime, midRecords[^1].SettlementTimeUtc);
        }

        [Test]
        public void GetFundingRateHistory_Limit2000AgainstDeepHistory_CapsReturnedCountAt1000()
        {
            const int totalRecords = 1200;
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            const long eightHoursMs = 8L * 3_600_000L;
            var history = new List<(long TimeMs, decimal Rate)>(totalRecords);
            for (var i = 0; i < totalRecords; i++)
            {
                history.Add((startMs + i * eightHoursMs, (i + 1) * 0.000001m));
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));

            var records = client.GetFundingRateHistory("BTCUSDT", 2000);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(1000, records.Count);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(history[^1].TimeMs).UtcDateTime, records[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(history[^1000].TimeMs).UtcDateTime, records[^1].SettlementTimeUtc);
        }

        [Test]
        public void GetFundingRateHistory_NonAdvancingMalformedDuplicateOrEmptyPage_TerminatesCleanly()
        {
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            const long eightHoursMs = 8L * 3_600_000L;
            var latest100 = new List<(long TimeMs, decimal Rate)>(100);
            for (var i = 0; i < 100; i++)
            {
                latest100.Add((startMs + (i + 50) * eightHoursMs, (i + 1) * 0.00001m));
            }
            var latest100Json = SerializeFundingRateRecords(latest100);

            // Case A: non-advancing duplicate timestamp on follow-up pages -> unbridged wave MUST be discarded (zero holes)
            var stuckTimeMs = startMs + 10 * eightHoursMs;
            var stuckPage = new List<(long TimeMs, decimal Rate)>(100);
            for (var i = 0; i < 100; i++)
            {
                stuckPage.Add((stuckTimeMs, 0.000123m));
            }
            var stuckJson = SerializeFundingRateRecords(stuckPage);

            var stuckCall = 0;
            var stuckClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ =>
            {
                stuckCall++;
                return stuckCall == 1 ? Ok(latest100Json) : Ok(stuckJson);
            });
            var stuckRecords = stuckClient.GetFundingRateHistory("BTCUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(stuckClient.BaseUrl, stuckClient.CapturedRequests);
            Assert.LessOrEqual(stuckClient.CapturedRequests.Count, 3, "non-advancing page must terminate immediately");
            Assert.AreEqual(100, stuckRecords.Count, "unbridged stagnant wave must be discarded so no gapped records are spliced in");
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(latest100[^1].TimeMs).UtcDateTime, stuckRecords[0].SettlementTimeUtc);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(latest100[0].TimeMs).UtcDateTime, stuckRecords[^1].SettlementTimeUtc);

            // Case B: transient empty page on Page 2
            var emptyCall = 0;
            var emptyClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ =>
            {
                emptyCall++;
                return emptyCall == 1 ? Ok(latest100Json) : Ok("[]");
            });
            var emptyRecords = emptyClient.GetFundingRateHistory("BTCUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(emptyClient.BaseUrl, emptyClient.CapturedRequests);
            Assert.AreEqual(2, emptyClient.CapturedRequests.Count);
            Assert.AreEqual(100, emptyRecords.Count);

            // Case C: malformed items on Page 2
            var malformedCall = 0;
            var malformedClient = new StubFuturesRestApiClient(ProductionFuturesUrl, _ =>
            {
                malformedCall++;
                return malformedCall == 1
                    ? Ok(latest100Json)
                    : Ok("[{\"symbol\":\"BTCUSDT\",\"fundingTime\":\"not-a-number\",\"fundingRate\":\"bad\"}]");
            });
            var malformedRecords = malformedClient.GetFundingRateHistory("BTCUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(malformedClient.BaseUrl, malformedClient.CapturedRequests);
            Assert.AreEqual(2, malformedClient.CapturedRequests.Count);
            Assert.AreEqual(100, malformedRecords.Count);
        }

        [Test]
        public void GetFundingRateHistory_MixedIntervalSwitch_8hTo4hTo1h_BridgesWithoutGapsOrDuplicates()
        {
            const int requestedLimit = 384;
            var history = new List<(long TimeMs, decimal Rate)>(400);
            var cursorMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));

            // 200 entries at 8h, then 100 entries at 4h, then 100 entries at 1h
            for (var i = 0; i < 200; i++)
            {
                history.Add((cursorMs + (i % 3), (history.Count + 1) * 0.000001m));
                cursorMs += 8L * 3_600_000L;
            }
            for (var i = 0; i < 100; i++)
            {
                history.Add((cursorMs + (i % 3), (history.Count + 1) * 0.000001m));
                cursorMs += 4L * 3_600_000L;
            }
            for (var i = 0; i < 100; i++)
            {
                history.Add((cursorMs + (i % 3), (history.Count + 1) * 0.000001m));
                cursorMs += 1L * 3_600_000L;
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, requestedLimit);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(requestedLimit, records.Count);

            // Must match exact 384 most recent records across 1h, 4h, and 8h regimes without gaps or duplicates
            for (var i = 0; i < requestedLimit; i++)
            {
                var expected = history[history.Count - 1 - i];
                Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(expected.TimeMs).UtcDateTime, records[i].SettlementTimeUtc,
                    $"mismatch at index {i}");
                Assert.AreEqual(expected.Rate, records[i].Rate, $"rate mismatch at index {i}");
                if (i > 0)
                {
                    Assert.Less(records[i].SettlementTimeUtc, records[i - 1].SettlementTimeUtc);
                }
            }
        }

        [TestCase(1000, 100, 100)]
        [TestCase(1200, 0, 100)]
        public void GetFundingRateHistory_IntervalRelaxation_1hTo4hTo8h_ReanchorsAndBridgesWithoutGaps(
            int oneHourCount, int fourHourCount, int eightHourCount)
        {
            const int requestedLimit = 384;
            var history = new List<(long TimeMs, decimal Rate)>(oneHourCount + fourHourCount + eightHourCount);
            var cursorMs = ToMs(new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc));

            AppendRegime(history, ref cursorMs, oneHourCount, 1);
            AppendRegime(history, ref cursorMs, fourHourCount, 4);
            AppendRegime(history, ref cursorMs, eightHourCount, 8);

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, requestedLimit);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(requestedLimit, records.Count);
            for (var i = 0; i < requestedLimit; i++)
            {
                var expected = history[history.Count - 1 - i];
                Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(expected.TimeMs).UtcDateTime, records[i].SettlementTimeUtc,
                    $"mismatch at index {i}");
                Assert.AreEqual(expected.Rate, records[i].Rate, $"rate mismatch at index {i}");
                if (i > 0)
                {
                    Assert.Less(records[i].SettlementTimeUtc, records[i - 1].SettlementTimeUtc);
                }
            }
        }

        [TestCase(500, 900, 100, 384)]
        [TestCase(500, 1200, 100, 1000)]
        public void GetFundingRateHistory_SandwichRegime_8hTo1hTo8h_ReanchorsMidWaveAndBridgesWithoutGaps(
            int preEightHourCount, int midOneHourCount, int postEightHourCount, int requestedLimit)
        {
            var history = new List<(long TimeMs, decimal Rate)>(preEightHourCount + midOneHourCount + postEightHourCount);
            var cursorMs = ToMs(new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc));

            AppendRegime(history, ref cursorMs, preEightHourCount, 8);
            AppendRegime(history, ref cursorMs, midOneHourCount, 1);
            AppendRegime(history, ref cursorMs, postEightHourCount, 8);

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, requestedLimit);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(requestedLimit, records.Count);
            for (var i = 0; i < requestedLimit; i++)
            {
                var expected = history[history.Count - 1 - i];
                Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(expected.TimeMs).UtcDateTime, records[i].SettlementTimeUtc,
                    $"mismatch at index {i}");
                Assert.AreEqual(expected.Rate, records[i].Rate, $"rate mismatch at index {i}");
                if (i > 0)
                {
                    Assert.Less(records[i].SettlementTimeUtc, records[i - 1].SettlementTimeUtc);
                }
            }
        }

        [TestCase(200, 378, 384)]
        [TestCase(200, 100, 105)]
        public void GetFundingRateHistory_IntervalTightening_8hTo1hWithSmallRemaining_CrossesRegimeBoundary(
            int eightHourCount, int oneHourCount, int requestedLimit)
        {
            var history = new List<(long TimeMs, decimal Rate)>(eightHourCount + oneHourCount);
            var cursorMs = ToMs(new DateTime(2025, 6, 1, 0, 0, 0, DateTimeKind.Utc));

            for (var i = 0; i < eightHourCount; i++)
            {
                history.Add((cursorMs + (i % 3), (history.Count + 1) * 0.000001m));
                cursorMs += 8L * 3_600_000L;
            }
            for (var i = 0; i < oneHourCount; i++)
            {
                history.Add((cursorMs + (i % 3), (history.Count + 1) * 0.000001m));
                cursorMs += 1L * 3_600_000L;
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var brokerage = new StubFuturesBrokerage(client);

            var records = brokerage.GetFundingRateHistory(BtcPerp, requestedLimit);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(requestedLimit, records.Count);
            for (var i = 0; i < requestedLimit; i++)
            {
                var expected = history[history.Count - 1 - i];
                Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(expected.TimeMs).UtcDateTime, records[i].SettlementTimeUtc,
                    $"mismatch at index {i}");
                Assert.AreEqual(expected.Rate, records[i].Rate, $"rate mismatch at index {i}");
            }
        }

        [TestCase(HttpStatusCode.InternalServerError, false)]
        [TestCase(HttpStatusCode.TooManyRequests, false)]
        [TestCase(HttpStatusCode.OK, true)]
        public void GetFundingRateHistory_MidPaginationTransportOrHttpFailure_ReturnsEmptyListWithoutGaps(
            HttpStatusCode failureStatus, bool throwException)
        {
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            const long eightHoursMs = 8L * 3_600_000L;
            var history = new List<(long TimeMs, decimal Rate)>(500);
            for (var i = 0; i < 500; i++)
            {
                history.Add((startMs + i * eightHoursMs, (i + 1) * 0.000001m));
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var callCount = 0;
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
            {
                callCount++;
                // Fail on Wave 1 Page 2 (3rd overall HTTP call) so Wave 1 Page 1 already staged records
                if (callCount == 3)
                {
                    if (throwException)
                    {
                        throw new TimeoutException("mid-pagination timeout");
                    }

                    return Error(failureStatus, "mid-pagination error");
                }

                return SimulateMainnetFundingRateEndpoint(productionUri, req, history);
            });

            var records = client.GetFundingRateHistory("BTCUSDT", 384);

            AssertAllRequestsRespectMainnetWaf(client.BaseUrl, client.CapturedRequests);
            Assert.AreEqual(3, client.CapturedRequests.Count);
            Assert.IsEmpty(records, "IFundingRateHistoryProvider must return empty list on transport/HTTP failure");
        }

        [Test]
        public void GetFundingRateHistory_OutOfRangeFundingTime_SkipsBadItemAndPreservesValidRows()
        {
            const long t1 = 1700006400000L;
            const long t2 = 1700035200000L;
            var json = "[" +
                       $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t1},\"fundingRate\":\"0.00010000\"}}," +
                       "{\"symbol\":\"BTCUSDT\",\"fundingTime\":999999999999999999,\"fundingRate\":\"0.00050000\"}," +
                       "{\"symbol\":\"BTCUSDT\",\"fundingTime\":-1,\"fundingRate\":\"0.00050000\"}," +
                       $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{t2},\"fundingRate\":\"0.00020000\"}}" +
                       "]";

            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, _ => Ok(json));
            var records = client.GetFundingRateHistory("BTCUSDT", 100);

            Assert.AreEqual(2, records.Count);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(t2).UtcDateTime, records[0].SettlementTimeUtc);
            Assert.AreEqual(0.00020000m, records[0].Rate);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(t1).UtcDateTime, records[1].SettlementTimeUtc);
            Assert.AreEqual(0.00010000m, records[1].Rate);
        }

        [Test]
        public void GetFundingRateHistory_UsesDedicatedProcessWideRateGateOnEveryPage()
        {
            // Verify default FundingHistoryRateGate is non-null and shared process-wide across client instances
            using var futuresClient = new BinanceFuturesRestApiClient(
                new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", ProductionFuturesUrl, null);
            using var pmClient = new BinancePortfolioMarginRestApiClient(
                new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret", PapiUrl, SpotUrl, ProductionFuturesUrl, null);

            Assert.IsNotNull(futuresClient.FundingHistoryRateGate);
            Assert.AreSame(futuresClient.FundingHistoryRateGate, pmClient.FundingHistoryRateGate,
                "funding-rate rate gate must be shared process-wide across brokerage clients");

            // Verify every paginated /fundingRate call waits on FundingHistoryRateGate (4 pages * >= 60ms spacing >= 150ms)
            var startMs = ToMs(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            const long eightHoursMs = 8L * 3_600_000L;
            var history = new List<(long TimeMs, decimal Rate)>(500);
            for (var i = 0; i < 500; i++)
            {
                history.Add((startMs + i * eightHoursMs, (i + 1) * 0.000001m));
            }

            var productionUri = new Uri(ProductionFuturesUrl);
            var client = new StubFuturesRestApiClient(ProductionFuturesUrl, req =>
                SimulateMainnetFundingRateEndpoint(productionUri, req, history));
            using var gate = new RateGate(1, TimeSpan.FromMilliseconds(60));
            client.FundingHistoryRateGate = gate;

            var sw = Stopwatch.StartNew();
            var records = client.GetFundingRateHistory("BTCUSDT", 384);
            sw.Stop();

            Assert.AreEqual(384, records.Count);
            Assert.AreEqual(4, client.CapturedRequests.Count);
            Assert.GreaterOrEqual(sw.ElapsedMilliseconds, 150,
                $"expected 4 paginated calls through 60ms RateGate to take >= 150ms, elapsed={sw.ElapsedMilliseconds}ms");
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

        private static void AppendRegime(List<(long TimeMs, decimal Rate)> history, ref long cursorMs, int count, int intervalHours)
        {
            var stepMs = intervalHours * 3_600_000L;
            for (var i = 0; i < count; i++)
            {
                if (history.Count > 0)
                {
                    cursorMs += stepMs;
                }

                history.Add((cursorMs + (history.Count % 3), (history.Count + 1) * 0.000001m));
            }
        }

        private static string ResolveUri(Uri baseUrl, IRestRequest request) =>
            new RestClient(baseUrl).BuildUri(request).AbsoluteUri;

        private static void AssertAllRequestsRespectMainnetWaf(Uri baseUrl, IReadOnlyList<IRestRequest> requests)
        {
            Assert.IsNotEmpty(requests);
            foreach (var request in requests)
            {
                var uri = new RestClient(baseUrl).BuildUri(request);
                var query = ParseQueryString(uri.Query);
                Assert.IsFalse(query.ContainsKey("endTime"), $"endTime is blocked by CloudFront WAF: {uri.AbsoluteUri}");
                Assert.IsTrue(query.TryGetValue("limit", out var limitRaw), $"missing limit in {uri.AbsoluteUri}");
                Assert.IsTrue(int.TryParse(limitRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedLimit),
                    $"invalid limit in {uri.AbsoluteUri}");
                Assert.LessOrEqual(parsedLimit, 100, $"limit > 100 is blocked by CloudFront WAF: {uri.AbsoluteUri}");
                Assert.GreaterOrEqual(parsedLimit, 1, $"limit < 1 in {uri.AbsoluteUri}");
            }
        }

        private static IRestResponse SimulateMainnetFundingRateEndpoint(
            Uri baseUrl,
            IRestRequest request,
            IReadOnlyList<(long TimeMs, decimal Rate)> ascendingHistory)
        {
            var uri = new RestClient(baseUrl).BuildUri(request);
            var query = ParseQueryString(uri.Query);

            // Simulate Binance mainnet CloudFront WAF: 403 on endTime or limit > 100
            if (query.ContainsKey("endTime"))
            {
                return Error(HttpStatusCode.Forbidden, "CloudFront WAF blocks endTime");
            }

            var pageLimit = 100;
            if (query.TryGetValue("limit", out var limitRaw) &&
                int.TryParse(limitRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedLimit))
            {
                if (parsedLimit > 100)
                {
                    return Error(HttpStatusCode.Forbidden, "CloudFront WAF blocks limit > 100");
                }

                pageLimit = parsedLimit;
            }

            var slice = new List<(long TimeMs, decimal Rate)>(pageLimit);
            if (query.TryGetValue("startTime", out var startRaw) &&
                long.TryParse(startRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var startTimeMs))
            {
                // With startTime and no endTime, Binance returns ascending from the first entry >= startTime
                foreach (var item in ascendingHistory)
                {
                    if (item.TimeMs >= startTimeMs)
                    {
                        slice.Add(item);
                        if (slice.Count >= pageLimit)
                        {
                            break;
                        }
                    }
                }
            }
            else
            {
                // Without startTime, Binance returns the most recent pageLimit entries in ascending order
                var startIndex = Math.Max(0, ascendingHistory.Count - pageLimit);
                for (var i = startIndex; i < ascendingHistory.Count; i++)
                {
                    slice.Add(ascendingHistory[i]);
                }
            }

            return Ok(SerializeFundingRateRecords(slice));
        }

        private static Dictionary<string, string> ParseQueryString(string query)
        {
            var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (string.IsNullOrEmpty(query))
            {
                return result;
            }

            foreach (var part in query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var idx = part.IndexOf('=');
                if (idx >= 0)
                {
                    result[Uri.UnescapeDataString(part[..idx])] = Uri.UnescapeDataString(part[(idx + 1)..]);
                }
                else
                {
                    result[Uri.UnescapeDataString(part)] = string.Empty;
                }
            }

            return result;
        }

        private static string SerializeFundingRateRecords(IReadOnlyList<(long TimeMs, decimal Rate)> entries)
        {
            var parts = new string[entries.Count];
            for (var i = 0; i < entries.Count; i++)
            {
                var (timeMs, rate) = entries[i];
                parts[i] = $"{{\"symbol\":\"BTCUSDT\",\"fundingTime\":{timeMs},\"fundingRate\":\"{rate.ToString(CultureInfo.InvariantCulture)}\",\"markPrice\":\"50000.0\"}}";
            }

            return "[" + string.Join(",", parts) + "]";
        }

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
                FundingHistoryRateGate = null;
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
                FundingHistoryRateGate = null;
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
