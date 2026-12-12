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
using RestSharp;

namespace QuantConnect.Brokerages.Binance
{
    public abstract partial class BinanceBaseRestApiClient
    {
        private const int FundingRateMinLimit = 1;
        private const int FundingRateMaxLimit = 1000;
        private const int PremiumKlinePageLimit = 1500;
        private const long OneMinuteMilliseconds = 60_000L;
        private const int PremiumHistoryMaxPages = 500;

        /// <summary>
        /// Fetches settled funding rate history from the public futures endpoint
        /// (<c>GET {futuresApiPrefix}/fundingRate</c>) and returns records newest-first.
        /// </summary>
        protected List<FundingRateRecord> GetFundingRateHistoryCore(string futuresApiPrefix, string brokerageSymbol, int limit = 100)
        {
            if (string.IsNullOrWhiteSpace(brokerageSymbol))
            {
                return new List<FundingRateRecord>();
            }

            var clampedLimit = Math.Clamp(limit, FundingRateMinLimit, FundingRateMaxLimit);
            var endpoint = $"{futuresApiPrefix}/fundingRate?symbol={Uri.EscapeDataString(brokerageSymbol)}&limit={clampedLimit}";

            try
            {
                var request = new RestRequest(endpoint, Method.GET);
                var response = ExecuteRestRequest(request);
                if (response == null || response.StatusCode != HttpStatusCode.OK || string.IsNullOrWhiteSpace(response.Content))
                {
                    Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): request failed: " +
                              $"[{(int?)response?.StatusCode}] {response?.StatusDescription} {response?.ErrorMessage}");
                    return new List<FundingRateRecord>();
                }

                var array = JArray.Parse(response.Content);
                var records = new List<FundingRateRecord>(array.Count);
                foreach (var item in array)
                {
                    if (item is not JObject obj)
                    {
                        Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): unexpected non-object item in response.");
                        continue;
                    }

                    if (!TryParseLong(obj["fundingTime"], out var fundingTimeMs) ||
                        !TryParseDecimal(obj["fundingRate"], out var fundingRate))
                    {
                        Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): failed to parse entry: {obj.ToString(Formatting.None)}");
                        continue;
                    }

                    records.Add(new FundingRateRecord
                    {
                        Rate = fundingRate,
                        SettlementTimeUtc = DateTimeOffset.FromUnixTimeMilliseconds(fundingTimeMs).UtcDateTime
                    });
                }

                // Binance /fapi/v1/fundingRate returns ascending (oldest first); IFundingRateHistoryProvider requires newest first.
                records.Sort((a, b) => b.SettlementTimeUtc.CompareTo(a.SettlementTimeUtc));
                return records;
            }
            catch (Exception ex)
            {
                Log.Error($"{GetType().Name}.GetFundingRateHistory({brokerageSymbol}): {ex.Message}");
                return new List<FundingRateRecord>();
            }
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
