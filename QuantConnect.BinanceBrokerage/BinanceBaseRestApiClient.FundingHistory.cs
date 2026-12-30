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
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Util;
using RestSharp;

namespace QuantConnect.Brokerages.Binance
{
    public abstract partial class BinanceBaseRestApiClient
    {
        private const int FundingRateMinLimit = 1;
        private const int FundingRateMaxLimit = 1000;
        private const int FundingRatePageLimit = 100;
        private const long OneHourMilliseconds = 3_600_000L;
        private const long EightHoursMilliseconds = 8L * OneHourMilliseconds;
        private const long MinWaveLookbackMilliseconds = EightHoursMilliseconds + OneHourMilliseconds;
        private const long MaxUnixTimeMilliseconds = 253_402_300_799_999L;
        private const int FundingHistoryMaxPagesCap = 20;
        private const int IntervalInferenceWindowSize = 5;
        private const int MaxWaveReanchors = 3;
        private const int PremiumKlinePageLimit = 1500;
        private const long OneMinuteMilliseconds = 60_000L;
        private const int PremiumHistoryMaxPages = 500;

        // Binance enforces a separate 500 req / 5 min / IP limit on /fapi/v1/fundingRate
        // (shared with /fapi/v1/fundingInfo). 1 req / 720 ms (~416 req / 5 min) leaves safe headroom.
        private static readonly RateGate DefaultFundingHistoryRateGate = new RateGate(1, TimeSpan.FromMilliseconds(720));

        /// <summary>
        /// Dedicated process-wide rate limiter for Binance <c>/fapi/v1/fundingRate</c>.
        /// Internal setter allows unit tests to inject a fast or observable gate.
        /// </summary>
        internal RateGate FundingHistoryRateGate { get; set; } = DefaultFundingHistoryRateGate;

        /// <summary>
        /// Fetches settled funding rate history from the public futures endpoint
        /// (<c>GET {futuresApiPrefix}/fundingRate</c>) and returns records newest-first.
        /// Enforces <c>limit &lt;= 100</c> and never sends <c>endTime</c> to stay compatible
        /// with Binance mainnet CloudFront WAF rules.
        /// </summary>
        protected List<FundingRateRecord> GetFundingRateHistoryCore(string futuresApiPrefix, string brokerageSymbol, int limit = 100)
        {
            if (string.IsNullOrWhiteSpace(brokerageSymbol))
            {
                return new List<FundingRateRecord>();
            }

            var clampedLimit = Math.Clamp(limit, FundingRateMinLimit, FundingRateMaxLimit);
            var escapedSymbol = Uri.EscapeDataString(brokerageSymbol);

            var firstPageLimit = Math.Min(clampedLimit, FundingRatePageLimit);
            if (!TryFetchFundingRatePage(futuresApiPrefix, escapedSymbol, brokerageSymbol, firstPageLimit, null, out var firstPage, out var firstRawCount) ||
                firstPage.Count == 0)
            {
                return new List<FundingRateRecord>();
            }

            var byTime = new Dictionary<long, FundingRateRecord>(clampedLimit);
            var oldestFetchedMs = long.MaxValue;
            foreach (var entry in firstPage)
            {
                byTime[entry.FundingTimeMs] = entry.Record;
                if (entry.FundingTimeMs < oldestFetchedMs)
                {
                    oldestFetchedMs = entry.FundingTimeMs;
                }
            }

            if (clampedLimit > FundingRatePageLimit && firstRawCount >= FundingRatePageLimit)
            {
                var maxForwardPages = Math.Min(
                    FundingHistoryMaxPagesCap,
                    ((clampedLimit + FundingRatePageLimit - 1) / FundingRatePageLimit) + 6);
                var forwardPages = 0;

                while (byTime.Count < clampedLimit && forwardPages < maxForwardPages)
                {
                    var targetEndMs = oldestFetchedMs;
                    var intervalMs = InferOldestFundingIntervalMs(byTime);
                    var remaining = clampedLimit - byTime.Count;
                    var lookbackMs = Math.Max(MinWaveLookbackMilliseconds, (long)remaining * intervalMs + (intervalMs / 2));
                    var waveStartMs = Math.Max(0L, targetEndMs - lookbackMs);
                    if (waveStartMs >= targetEndMs)
                    {
                        break;
                    }

                    var cursorStartTimeMs = waveStartMs;
                    var bridged = false;
                    var reanchored = false;
                    var reanchorCount = 0;
                    var isWaveFirstPage = true;
                    var waveMinMs = oldestFetchedMs;
                    var waveBuffer = new Dictionary<long, FundingRateRecord>();

                    while (forwardPages < maxForwardPages)
                    {
                        forwardPages++;
                        if (!TryFetchFundingRatePage(futuresApiPrefix, escapedSymbol, brokerageSymbol, FundingRatePageLimit, cursorStartTimeMs, out var page, out var rawCount))
                        {
                            // Transport/HTTP/JSON failure: honor IFundingRateHistoryProvider ("Empty list on failure")
                            // so callers retry instead of locking in truncated or gapped history.
                            return new List<FundingRateRecord>();
                        }

                        if (page.Count == 0)
                        {
                            break;
                        }

                        var minPageTimeMs = long.MaxValue;
                        var maxPageTimeMs = long.MinValue;
                        foreach (var entry in page)
                        {
                            if (entry.FundingTimeMs < minPageTimeMs)
                            {
                                minPageTimeMs = entry.FundingTimeMs;
                            }
                            if (entry.FundingTimeMs > maxPageTimeMs)
                            {
                                maxPageTimeMs = entry.FundingTimeMs;
                            }
                        }

                        // Dynamic overshoot re-anchoring (e.g. 1h -> 4h -> 8h relaxation or 8h -> 1h -> 8h sandwich):
                        // if any full unbridged page reveals denser historical settlements that exceed the
                        // remaining page budget (or first-page ideal budget), discard the ancient pages and re-anchor closer.
                        if (rawCount >= FundingRatePageLimit &&
                            maxPageTimeMs < targetEndMs &&
                            reanchorCount < MaxWaveReanchors)
                        {
                            var observedSpanMs = maxPageTimeMs - minPageTimeMs;
                            if (observedSpanMs > 0 && page.Count > 1)
                            {
                                var gapToTargetMs = targetEndMs - maxPageTimeMs;
                                var projectedAdditionalPages = (gapToTargetMs + observedSpanMs - 1) / observedSpanMs;
                                var remainingBudget = maxForwardPages - forwardPages;
                                var idealAdditionalPages = ((remaining + FundingRatePageLimit - 1) / FundingRatePageLimit) + 1;
                                if (remainingBudget >= 1 &&
                                    ((isWaveFirstPage && projectedAdditionalPages > idealAdditionalPages) ||
                                     projectedAdditionalPages > remainingBudget))
                                {
                                    var observedIntervalMs = Math.Clamp(
                                        observedSpanMs / (page.Count - 1),
                                        OneHourMilliseconds,
                                        EightHoursMilliseconds);
                                    var recordsToFetch = Math.Min(
                                        remaining,
                                        Math.Max(1, remainingBudget * FundingRatePageLimit - 12));
                                    var reanchorLookbackMs = Math.Max(
                                        MinWaveLookbackMilliseconds,
                                        (long)recordsToFetch * observedIntervalMs + EightHoursMilliseconds);
                                    var reanchorStartMs = Math.Max(0L, targetEndMs - reanchorLookbackMs);
                                    if (reanchorStartMs > maxPageTimeMs &&
                                        reanchorStartMs > cursorStartTimeMs &&
                                        reanchorStartMs < targetEndMs)
                                    {
                                        waveBuffer.Clear();
                                        waveStartMs = reanchorStartMs;
                                        cursorStartTimeMs = reanchorStartMs;
                                        waveMinMs = oldestFetchedMs;
                                        reanchored = true;
                                        reanchorCount++;
                                        isWaveFirstPage = true;
                                        continue;
                                    }
                                }
                            }
                        }

                        isWaveFirstPage = false;
                        foreach (var entry in page)
                        {
                            waveBuffer[entry.FundingTimeMs] = entry.Record;
                            if (entry.FundingTimeMs < waveMinMs)
                            {
                                waveMinMs = entry.FundingTimeMs;
                            }
                        }

                        if (maxPageTimeMs >= targetEndMs)
                        {
                            bridged = true;
                            break;
                        }

                        if (rawCount < FundingRatePageLimit || maxPageTimeMs < cursorStartTimeMs)
                        {
                            break;
                        }

                        cursorStartTimeMs = maxPageTimeMs + 1;
                    }

                    if (!bridged)
                    {
                        // Discard unbridged waveBuffer so byTime never develops internal holes.
                        break;
                    }

                    foreach (var kvp in waveBuffer)
                    {
                        byTime[kvp.Key] = kvp.Value;
                    }

                    if (waveStartMs == 0L || waveMinMs >= oldestFetchedMs)
                    {
                        break;
                    }

                    // If we did not discard earlier history via re-anchor and Binance returned no
                    // settlements in a >= 9h window before waveMinMs, we hit the symbol's listing start.
                    if (!reanchored && waveMinMs - waveStartMs >= MinWaveLookbackMilliseconds)
                    {
                        break;
                    }

                    oldestFetchedMs = waveMinMs;
                }
            }

            // Binance /fapi/v1/fundingRate returns ascending (oldest first); IFundingRateHistoryProvider requires newest first.
            var records = new List<FundingRateRecord>(byTime.Values);
            records.Sort((a, b) => b.SettlementTimeUtc.CompareTo(a.SettlementTimeUtc));
            if (records.Count > clampedLimit)
            {
                records.RemoveRange(clampedLimit, records.Count - clampedLimit);
            }

            return records;
        }

        private bool TryFetchFundingRatePage(
            string futuresApiPrefix,
            string escapedSymbol,
            string brokerageSymbol,
            int pageLimit,
            long? startTimeMs,
            out List<(long FundingTimeMs, FundingRateRecord Record)> parsed,
            out int rawCount)
        {
            parsed = null;
            rawCount = 0;

            var safeLimit = Math.Clamp(pageLimit, FundingRateMinLimit, FundingRatePageLimit);
            var endpoint = startTimeMs.HasValue
                ? $"{futuresApiPrefix}/fundingRate?symbol={escapedSymbol}&startTime={startTimeMs.Value}&limit={safeLimit}"
                : $"{futuresApiPrefix}/fundingRate?symbol={escapedSymbol}&limit={safeLimit}";

            try
            {
                FundingHistoryRateGate?.WaitToProceed();
                var request = new RestRequest(endpoint, Method.GET);
                var response = ExecuteRestRequest(request);
                if (response == null || response.StatusCode != HttpStatusCode.OK || string.IsNullOrWhiteSpace(response.Content))
                {
                    Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): request failed: " +
                              $"[{(int?)response?.StatusCode}] {response?.StatusDescription} {response?.ErrorMessage}");
                    return false;
                }

                var array = JArray.Parse(response.Content);
                rawCount = array.Count;
                var page = new List<(long FundingTimeMs, FundingRateRecord Record)>(array.Count);
                foreach (var item in array)
                {
                    if (item is not JObject obj)
                    {
                        Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): unexpected non-object item in response.");
                        continue;
                    }

                    if (!TryParseLong(obj["fundingTime"], out var fundingTimeMs) ||
                        fundingTimeMs < 0 || fundingTimeMs > MaxUnixTimeMilliseconds ||
                        !TryParseDecimal(obj["fundingRate"], out var fundingRate))
                    {
                        Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): failed to parse entry: {obj.ToString(Formatting.None)}");
                        continue;
                    }

                    page.Add((fundingTimeMs, new FundingRateRecord
                    {
                        Rate = fundingRate,
                        SettlementTimeUtc = DateTimeOffset.FromUnixTimeMilliseconds(fundingTimeMs).UtcDateTime
                    }));
                }

                parsed = page;
                return true;
            }
            catch (Exception ex)
            {
                Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): {ex.Message}");
                return false;
            }
        }

        private static long InferOldestFundingIntervalMs(Dictionary<long, FundingRateRecord> byTime)
        {
            if (byTime.Count < 2)
            {
                return EightHoursMilliseconds;
            }

            var times = new List<long>(byTime.Keys);
            times.Sort();

            var sampleCount = Math.Min(times.Count, IntervalInferenceWindowSize);
            var deltas = new List<long>(sampleCount - 1);
            for (var i = 1; i < sampleCount; i++)
            {
                var delta = times[i] - times[i - 1];
                if (delta > 0)
                {
                    deltas.Add(delta);
                }
            }

            if (deltas.Count == 0)
            {
                return EightHoursMilliseconds;
            }

            deltas.Sort();
            var median = deltas[deltas.Count / 2];
            return Math.Clamp(median, OneHourMilliseconds, EightHoursMilliseconds);
        }

        /// <summary>
        /// Fetches 1-minute premium index kline history from the public futures endpoint
        /// (<c>GET {futuresApiPrefix}/premiumIndexKlines</c>), paginating forward and returning
        /// records strictly within <c>(startUtc, endUtc]</c>, oldest-first.
        /// </summary>
        protected List<PremiumRecord> GetPremiumHistoryCore(string futuresApiPrefix, string brokerageSymbol, DateTime startUtc, DateTime endUtc)
        {
            if (string.IsNullOrWhiteSpace(brokerageSymbol))
            {
                return new List<PremiumRecord>();
            }

            var startMs = ToUnixTimeMillisecondsUtc(startUtc);
            var endMs = ToUnixTimeMillisecondsUtc(endUtc);
            if (endMs <= startMs)
            {
                return new List<PremiumRecord>();
            }

            try
            {
                var escapedSymbol = Uri.EscapeDataString(brokerageSymbol);
                var records = new List<PremiumRecord>();
                var seen = new HashSet<long>();
                var curStartMs = startMs + 1;
                var pages = 0;

                while (curStartMs <= endMs)
                {
                    if (++pages > PremiumHistoryMaxPages)
                    {
                        Log.Error($"{GetType().Name}.GetPremiumHistory({brokerageSymbol}): exceeded maximum page limit ({PremiumHistoryMaxPages}); stopping pagination.");
                        break;
                    }

                    var endpoint = $"{futuresApiPrefix}/premiumIndexKlines?symbol={escapedSymbol}&interval=1m&startTime={curStartMs}&endTime={endMs}&limit={PremiumKlinePageLimit}";
                    var request = new RestRequest(endpoint, Method.GET);
                    var response = ExecuteRestRequest(request);
                    if (response == null || response.StatusCode != HttpStatusCode.OK || string.IsNullOrWhiteSpace(response.Content))
                    {
                        Log.Error($"{GetType().Name}.GetPremiumHistory({brokerageSymbol}): request failed: " +
                                  $"[{(int?)response?.StatusCode}] {response?.StatusDescription} {response?.ErrorMessage}");
                        return new List<PremiumRecord>();
                    }

                    var array = JArray.Parse(response.Content);
                    if (array.Count == 0)
                    {
                        break;
                    }

                    var lastOpenTimeMs = long.MinValue;
                    foreach (var item in array)
                    {
                        if (item is not JArray row || row.Count < 5 ||
                            !TryParseLong(row[0], out var openTimeMs) ||
                            !TryParseDecimal(row[4], out var closePremium))
                        {
                            Log.Error($"{GetType().Name}.GetPremiumHistory({brokerageSymbol}): failed to parse kline entry: {item?.ToString(Formatting.None)}");
                            continue;
                        }

                        if (openTimeMs > lastOpenTimeMs)
                        {
                            lastOpenTimeMs = openTimeMs;
                        }

                        if (openTimeMs <= startMs || openTimeMs > endMs)
                        {
                            continue;
                        }

                        if (!seen.Add(openTimeMs))
                        {
                            continue;
                        }

                        records.Add(new PremiumRecord
                        {
                            Premium = closePremium,
                            TimestampUtc = DateTimeOffset.FromUnixTimeMilliseconds(openTimeMs).UtcDateTime
                        });
                    }

                    if (lastOpenTimeMs == long.MinValue)
                    {
                        break;
                    }

                    var nextStartMs = lastOpenTimeMs + OneMinuteMilliseconds;
                    if (nextStartMs <= curStartMs)
                    {
                        break;
                    }

                    curStartMs = nextStartMs;
                }

                records.Sort((a, b) => a.TimestampUtc.CompareTo(b.TimestampUtc));
                return records;
            }
            catch (Exception ex)
            {
                Log.Error($"{GetType().Name}.GetPremiumHistory({brokerageSymbol}): {ex.Message}");
                return new List<PremiumRecord>();
            }
        }

        private static long ToUnixTimeMillisecondsUtc(DateTime utcTime)
        {
            var normalized = utcTime.Kind switch
            {
                DateTimeKind.Utc => utcTime,
                DateTimeKind.Local => utcTime.ToUniversalTime(),
                _ => DateTime.SpecifyKind(utcTime, DateTimeKind.Utc)
            };
            return new DateTimeOffset(normalized).ToUnixTimeMilliseconds();
        }

        private static bool TryParseLong(JToken token, out long value)
        {
            if (token == null || token.Type == JTokenType.Null)
            {
                value = 0;
                return false;
            }

            if (token.Type == JTokenType.Integer)
            {
                value = token.Value<long>();
                return true;
            }

            return long.TryParse(token.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out value);
        }

        private static bool TryParseDecimal(JToken token, out decimal value)
        {
            if (token == null || token.Type == JTokenType.Null)
            {
                value = 0m;
                return false;
            }

            if (token.Type == JTokenType.Integer || token.Type == JTokenType.Float)
            {
                value = token.Value<decimal>();
                return true;
            }

            return decimal.TryParse(token.ToString(), NumberStyles.Any, CultureInfo.InvariantCulture, out value);
        }
    }
}
