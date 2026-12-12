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
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using Newtonsoft.Json;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Configuration;
using QuantConnect.Logging;
using QuantConnect.Securities;
using RestSharp;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Represents a pair of symbols for arbitrage trading
    /// Implements IEnumerable for Python tuple unpacking: for spot, futures in pairs
    /// </summary>
    public readonly struct SymbolPair : IEnumerable<Symbol>
    {
        private readonly Symbol _first;
        private readonly Symbol _second;

        /// <summary>
        /// Creates a new SymbolPair
        /// </summary>
        /// <param name="first">First symbol (e.g., Spot)</param>
        /// <param name="second">Second symbol (e.g., Futures)</param>
        public SymbolPair(Symbol first, Symbol second)
        {
            _first = first;
            _second = second;
        }

        /// <summary>
        /// Indexer access: pair[0], pair[1]
        /// </summary>
        public Symbol this[int index] => index == 0 ? _first : _second;

        /// <summary>
        /// Deconstruct for C# pattern matching: var (spot, futures) = pair;
        /// </summary>
        public void Deconstruct(out Symbol first, out Symbol second)
        {
            first = _first;
            second = _second;
        }

        /// <summary>
        /// Enumerator for Python tuple unpacking: for spot, futures in pairs
        /// </summary>
        public IEnumerator<Symbol> GetEnumerator()
        {
            yield return _first;
            yield return _second;
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        /// <summary>
        /// String representation for debugging
        /// </summary>
        public override string ToString() => $"{_first?.Value} <-> {_second?.Value}";
    }

    /// <summary>
    /// Helper class for matching Binance Spot-Future pairs with volume filtering
    /// Provides methods to identify and query qualified trading pairs based on 24h volume
    /// </summary>
    public static class BinancePairMatcher
    {
        /// <summary>
        /// Default minimum 24h volume threshold in USDT
        /// </summary>
        public const decimal DefaultMinVolumeUsdt = 300000m;

        /// <summary>
        /// Explicit override config key for the Spot endpoint this class reads exchangeInfo and 24h volume from.
        /// </summary>
        public const string SpotRestApiUrlKeyName = "binance-pair-matcher-api-url";

        /// <summary>
        /// Explicit override config key for the Futures endpoint this class reads exchangeInfo and 24h volume from.
        /// </summary>
        public const string FuturesRestApiUrlKeyName = "binance-pair-matcher-fapi-url";

        private const string DefaultSpotRestApiUrl = "https://api.binance.com";
        private const string DefaultFuturesRestApiUrl = "https://fapi.binance.com";

        /// <summary>
        /// Binance Spot REST endpoint used for active-symbol and 24h volume filtering.
        /// Resolution order:
        /// <c>binance-pair-matcher-api-url</c> (explicit override) →
        /// <c>binance-api-url</c> →
        /// <c>binance-spot-api-url</c> →
        /// <c>https://api.binance.com</c>.
        /// </summary>
        /// <remarks>
        /// Following the active environment's trading host ensures testnet/demo runs only select
        /// pairs that actually exist and trade on that demo host (preventing production-only
        /// ghost symbols that never emit quotes on Demo WebSockets), while production runs
        /// continue to hit <c>https://api.binance.com</c> by default.
        /// </remarks>
        internal static string SpotRestApiUrl => Resolve(
            DefaultSpotRestApiUrl,
            SpotRestApiUrlKeyName,
            "binance-api-url",
            BinancePortfolioMarginBrokerageFactory.SpotApiUrlKey);

        /// <summary>
        /// Binance UM Futures REST endpoint used for active-symbol and 24h volume filtering.
        /// Resolution order:
        /// <c>binance-pair-matcher-fapi-url</c> (explicit override) →
        /// <c>binance-fapi-url</c> →
        /// <c>binance-futures-api-url</c> →
        /// <c>https://fapi.binance.com</c>.
        /// </summary>
        internal static string FuturesRestApiUrl => Resolve(
            DefaultFuturesRestApiUrl,
            FuturesRestApiUrlKeyName,
            BinanceFuturesBrokerageFactory.ApiUrlKeyName,
            BinancePortfolioMarginBrokerageFactory.FuturesApiUrlKey);

        /// <summary>
        /// Reads the first non-blank endpoint from <paramref name="keys"/> in priority order,
        /// falling back to <paramref name="fallback"/> when every key is absent or blank.
        /// </summary>
        /// <remarks>
        /// The blank case is not hypothetical: config.json carries empty-string placeholders for
        /// most optional keys, so a key added and left empty is the likely shape of a
        /// half-finished edit. Config.Get returns that empty string rather than its default, which
        /// would hand RestClient an empty base URL - a failure that surfaces as "no pairs matched"
        /// rather than as a configuration error.
        /// </remarks>
        private static string Resolve(string fallback, params string[] keys)
        {
            foreach (var key in keys)
            {
                var configured = Config.Get(key, string.Empty);
                if (!string.IsNullOrWhiteSpace(configured))
                {
                    return configured.Trim();
                }
            }

            return fallback;
        }

        /// <summary>
        /// Gets regular crypto Spot-Future pairs with active-listing intersection and dual-leg volume filtering.
        /// Both Spot and UM Futures must be actively trading in the configured environment and meet the minimum volume threshold.
        /// </summary>
        /// <param name="minVolumeUsdt">Minimum 24h USDT volume threshold</param>
        /// <returns>List of SymbolPair sorted by volume descending</returns>
        public static List<SymbolPair> GetSpotFuturePairs(
            decimal minVolumeUsdt = DefaultMinVolumeUsdt)
        {
            return GetSpotFuturePairs(minVolumeUsdt, SpotRestApiUrl, FuturesRestApiUrl);
        }

        /// <summary>
        /// Gets regular crypto Spot-Future pairs using explicit Spot and UM Futures REST base URLs.
        /// </summary>
        /// <param name="minVolumeUsdt">Minimum 24h USDT volume threshold</param>
        /// <param name="spotRestApiUrl">Spot REST base URL (falls back to <see cref="SpotRestApiUrl"/> when blank)</param>
        /// <param name="futuresRestApiUrl">UM Futures REST base URL (falls back to <see cref="FuturesRestApiUrl"/> when blank)</param>
        /// <returns>List of SymbolPair sorted by volume descending</returns>
        public static List<SymbolPair> GetSpotFuturePairs(
            decimal minVolumeUsdt,
            string spotRestApiUrl,
            string futuresRestApiUrl)
        {
            var resolvedSpotUrl = string.IsNullOrWhiteSpace(spotRestApiUrl) ? SpotRestApiUrl : spotRestApiUrl.Trim();
            var resolvedFuturesUrl = string.IsNullOrWhiteSpace(futuresRestApiUrl) ? FuturesRestApiUrl : futuresRestApiUrl.Trim();

            return GetSpotFuturePairs(
                minVolumeUsdt,
                GetAllSpotFuturePairsInternal,
                () => GetSpotTickers(resolvedSpotUrl),
                () => GetFuturesTickers(resolvedFuturesUrl),
                () => GetActiveSpotSymbols(resolvedSpotUrl),
                () => GetActiveFuturesSymbols(resolvedFuturesUrl));
        }

        /// <summary>
        /// Injectable core used by <see cref="GetSpotFuturePairs(decimal, string, string)"/> and offline unit tests.
        /// </summary>
        internal static List<SymbolPair> GetSpotFuturePairs(
            decimal minVolumeUsdt,
            Func<List<SymbolPair>> candidatePairsProvider,
            Func<PriceChangeStatistics[]> spotTickersProvider,
            Func<PriceChangeStatistics[]> futuresTickersProvider,
            Func<HashSet<string>> activeSpotSymbolsProvider = null,
            Func<HashSet<string>> activeFuturesSymbolsProvider = null)
        {
            try
            {
                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): Starting with minVolume={minVolumeUsdt} USDT");

                // Get all spot-future pairs from database
                var allPairs = candidatePairsProvider?.Invoke() ?? new List<SymbolPair>();
                if (allPairs.Count == 0)
                {
                    Log.Trace("BinancePairMatcher.GetSpotFuturePairs(): No spot-future pairs found in database");
                    return new List<SymbolPair>();
                }

                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): Found {allPairs.Count} pairs in database");

                // Apply active-listing intersection and dual-leg volume filter
                var filteredPairs = FilterByVolume(
                    allPairs,
                    minVolumeUsdt,
                    spotTickersProvider?.Invoke(),
                    futuresTickersProvider?.Invoke(),
                    activeSpotSymbolsProvider?.Invoke(),
                    activeFuturesSymbolsProvider?.Invoke());

                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): {filteredPairs.Count} pairs passed active-listing & volume filter");

                return filteredPairs;
            }
            catch (Exception ex)
            {
                Log.Error(ex, "BinancePairMatcher.GetSpotFuturePairs(): Error getting spot-future pairs");
                return new List<SymbolPair>();
            }
        }

        /// <summary>
        /// Gets all Spot-Future pairs from SymbolPropertiesDatabase
        /// Matches symbols with the same name in both Crypto and CryptoFuture security types
        /// </summary>
        /// <returns>List of SymbolPair (SpotSymbol, FuturesSymbol)</returns>
        private static List<SymbolPair> GetAllSpotFuturePairsInternal()
        {
            var result = new List<SymbolPair>();
            var database = SymbolPropertiesDatabase.FromDataFolder();

            // Get all Spot symbols (Crypto)
            var spotSymbols = database.GetSymbolPropertiesList(Market.Binance, SecurityType.Crypto)
                .Select(kvp => kvp.Key.Symbol)
                .ToHashSet();

            // Get all Futures symbols (CryptoFuture)
            var futuresSymbols = database.GetSymbolPropertiesList(Market.Binance, SecurityType.CryptoFuture)
                .Select(kvp => kvp.Key.Symbol)
                .ToHashSet();

            // Find common symbols (exist in both Spot and Futures)
            var commonSymbols = spotSymbols.Intersect(futuresSymbols);

            foreach (var symbolValue in commonSymbols)
            {
                var spotSymbol = Symbol.Create(symbolValue, SecurityType.Crypto, Market.Binance);
                var futuresSymbol = Symbol.Create(symbolValue, SecurityType.CryptoFuture, Market.Binance);
                result.Add(new SymbolPair(spotSymbol, futuresSymbol));
            }

            return result;
        }

        /// <summary>
        /// Filters SymbolPairs by active trading status (Spot ∩ UM Futures) and volume threshold.
        /// Both Spot and Futures legs must be actively trading in the target environment and meet the minimum volume threshold.
        /// </summary>
        private static List<SymbolPair> FilterByVolume(
            List<SymbolPair> pairs,
            decimal minVolumeUsdt,
            PriceChangeStatistics[] spotTickerArray,
            PriceChangeStatistics[] futuresTickerArray,
            HashSet<string> activeSpotSymbols,
            HashSet<string> activeFuturesSymbols)
        {
            var spotTickers = IndexTickers(spotTickerArray);
            var futuresTickers = IndexTickers(futuresTickerArray);

            if (spotTickers == null || futuresTickers == null)
            {
                Log.Error("BinancePairMatcher.FilterByVolume(): Failed to fetch Spot or Futures 24h tickers");
                return new List<SymbolPair>();
            }

            var qualifiedPairs = new List<(SymbolPair Pair, decimal MaxVolume)>();

            foreach (var pair in pairs)
            {
                bool allLegsQualified = true;
                decimal maxVolume = 0m;

                foreach (var symbol in pair)
                {
                    // Binance brokerage symbol format is same as LEAN (e.g., BTCUSDT)
                    var binanceSymbol = symbol.Value;
                    var isFutures = symbol.SecurityType == SecurityType.CryptoFuture;

                    var activeSymbols = isFutures ? activeFuturesSymbols : activeSpotSymbols;
                    if (activeSymbols != null && !activeSymbols.Contains(binanceSymbol))
                    {
                        allLegsQualified = false;
                        break;
                    }

                    var tickers = isFutures ? futuresTickers : spotTickers;

                    if (tickers.TryGetValue(binanceSymbol, out var ticker) &&
                        !string.IsNullOrEmpty(ticker.QuoteVolume) &&
                        decimal.TryParse(ticker.QuoteVolume, NumberStyles.Any, CultureInfo.InvariantCulture, out var volume))
                    {
                        if (volume < minVolumeUsdt)
                        {
                            allLegsQualified = false;
                            break;
                        }
                        maxVolume = Math.Max(maxVolume, volume);
                    }
                    else
                    {
                        // No ticker data available for this symbol in this environment
                        allLegsQualified = false;
                        break;
                    }
                }

                if (allLegsQualified)
                {
                    qualifiedPairs.Add((pair, maxVolume));
                }
            }

            // Sort by volume descending
            return qualifiedPairs
                .OrderByDescending(p => p.MaxVolume)
                .Select(p => p.Pair)
                .ToList();
        }

        private static Dictionary<string, PriceChangeStatistics> IndexTickers(PriceChangeStatistics[] tickers)
        {
            if (tickers == null)
            {
                return null;
            }

            var result = new Dictionary<string, PriceChangeStatistics>(StringComparer.Ordinal);
            foreach (var ticker in tickers)
            {
                if (!string.IsNullOrEmpty(ticker?.Symbol))
                {
                    result[ticker.Symbol] = ticker;
                }
            }
            return result;
        }

        /// <summary>
        /// Extracts actively trading Spot symbols (<c>status == "TRADING"</c>) from a Spot <c>exchangeInfo</c> payload.
        /// </summary>
        internal static HashSet<string> ParseActiveSpotSymbols(ExchangeInfo info)
        {
            if (info?.Symbols == null)
            {
                return null;
            }

            var active = new HashSet<string>(StringComparer.Ordinal);
            foreach (var symbol in info.Symbols)
            {
                if (!string.IsNullOrEmpty(symbol?.Name) &&
                    string.Equals(symbol.Status, "TRADING", StringComparison.OrdinalIgnoreCase))
                {
                    active.Add(symbol.Name);
                }
            }
            return active;
        }

        /// <summary>
        /// Extracts actively trading UM Futures perpetual symbols (<c>status == "TRADING"</c> and perpetual contract type)
        /// from a Futures <c>exchangeInfo</c> payload.
        /// </summary>
        internal static HashSet<string> ParseActiveFuturesSymbols(ExchangeInfo info)
        {
            if (info?.Symbols == null)
            {
                return null;
            }

            var active = new HashSet<string>(StringComparer.Ordinal);
            foreach (var symbol in info.Symbols)
            {
                if (!string.IsNullOrEmpty(symbol?.Name) &&
                    string.Equals(symbol.Status, "TRADING", StringComparison.OrdinalIgnoreCase) &&
                    (string.IsNullOrEmpty(symbol.ContractType) || BinanceExchangeInfoParser.IsPerpetual(symbol.ContractType)))
                {
                    active.Add(symbol.Name);
                }
            }
            return active;
        }

        /// <summary>
        /// Gets active trading symbols from Binance Spot <c>/api/v3/exchangeInfo</c>.
        /// </summary>
        private static HashSet<string> GetActiveSpotSymbols(string spotRestApiUrl)
        {
            try
            {
                var client = new RestClient(spotRestApiUrl);
                var request = new RestRequest("/api/v3/exchangeInfo", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK || string.IsNullOrEmpty(response.Content))
                {
                    Log.Error($"BinancePairMatcher.GetActiveSpotSymbols({spotRestApiUrl}): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return ParseActiveSpotSymbols(JsonConvert.DeserializeObject<ExchangeInfo>(response.Content));
            }
            catch (Exception ex)
            {
                Log.Error(ex, $"BinancePairMatcher.GetActiveSpotSymbols({spotRestApiUrl}): Error fetching spot exchangeInfo");
                return null;
            }
        }

        /// <summary>
        /// Gets active trading perpetual symbols from Binance UM Futures <c>/fapi/v1/exchangeInfo</c>.
        /// </summary>
        private static HashSet<string> GetActiveFuturesSymbols(string futuresRestApiUrl)
        {
            try
            {
                var client = new RestClient(futuresRestApiUrl);
                var request = new RestRequest("/fapi/v1/exchangeInfo", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK || string.IsNullOrEmpty(response.Content))
                {
                    Log.Error($"BinancePairMatcher.GetActiveFuturesSymbols({futuresRestApiUrl}): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return ParseActiveFuturesSymbols(JsonConvert.DeserializeObject<ExchangeInfo>(response.Content));
            }
            catch (Exception ex)
            {
                Log.Error(ex, $"BinancePairMatcher.GetActiveFuturesSymbols({futuresRestApiUrl}): Error fetching futures exchangeInfo");
                return null;
            }
        }

        /// <summary>
        /// Gets 24hr ticker statistics from Binance Spot API
        /// </summary>
        /// <returns>Array of PriceChangeStatistics or null on failure</returns>
        private static PriceChangeStatistics[] GetSpotTickers(string spotRestApiUrl)
        {
            try
            {
                var client = new RestClient(spotRestApiUrl);
                var request = new RestRequest("/api/v3/ticker/24hr", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK)
                {
                    Log.Error($"BinancePairMatcher.GetSpotTickers({spotRestApiUrl}): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return JsonConvert.DeserializeObject<PriceChangeStatistics[]>(response.Content);
            }
            catch (Exception ex)
            {
                Log.Error(ex, $"BinancePairMatcher.GetSpotTickers({spotRestApiUrl}): Error fetching spot tickers");
                return null;
            }
        }

        /// <summary>
        /// Gets 24hr ticker statistics from Binance Futures API
        /// </summary>
        /// <returns>Array of PriceChangeStatistics or null on failure</returns>
        private static PriceChangeStatistics[] GetFuturesTickers(string futuresRestApiUrl)
        {
            try
            {
                var client = new RestClient(futuresRestApiUrl);
                var request = new RestRequest("/fapi/v1/ticker/24hr", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK)
                {
                    Log.Error($"BinancePairMatcher.GetFuturesTickers({futuresRestApiUrl}): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return JsonConvert.DeserializeObject<PriceChangeStatistics[]>(response.Content);
            }
            catch (Exception ex)
            {
                Log.Error(ex, $"BinancePairMatcher.GetFuturesTickers({futuresRestApiUrl}): Error fetching futures tickers");
                return null;
            }
        }
    }
}
