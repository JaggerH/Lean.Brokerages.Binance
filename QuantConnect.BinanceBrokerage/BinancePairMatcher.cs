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
        /// Binance Spot REST API base URL
        /// </summary>
        private const string SpotRestApiUrl = "https://api.binance.com";

        /// <summary>
        /// Binance Futures REST API base URL
        /// </summary>
        private const string FuturesRestApiUrl = "https://fapi.binance.com";

        /// <summary>
        /// Gets regular crypto Spot-Future pairs with dual-leg volume filtering
        /// Both Spot and Futures must meet minimum volume threshold
        /// </summary>
        /// <param name="minVolumeUsdt">Minimum 24h USDT volume threshold</param>
        /// <returns>List of SymbolPair sorted by combined volume descending</returns>
        public static List<SymbolPair> GetSpotFuturePairs(
            decimal minVolumeUsdt = DefaultMinVolumeUsdt)
        {
            try
            {
                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): Starting with minVolume={minVolumeUsdt} USDT");

                // Get all spot-future pairs from database
                var allPairs = GetAllSpotFuturePairsInternal();
                if (allPairs.Count == 0)
                {
                    Log.Trace("BinancePairMatcher.GetSpotFuturePairs(): No spot-future pairs found in database");
                    return new List<SymbolPair>();
                }

                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): Found {allPairs.Count} pairs in database");

                // Apply volume filter (both legs must meet threshold)
                var filteredPairs = FilterByVolume(allPairs, minVolumeUsdt);

                Log.Trace($"BinancePairMatcher.GetSpotFuturePairs(): {filteredPairs.Count} pairs passed volume filter");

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
        /// Filters SymbolPairs by volume threshold
        /// Both Spot and Futures legs must meet the minimum volume threshold
        /// </summary>
        /// <param name="pairs">List of SymbolPairs to filter</param>
        /// <param name="minVolumeUsdt">Minimum 24h USDT volume threshold</param>
        /// <returns>Filtered list of SymbolPairs with volume data, sorted by volume descending</returns>
        private static List<SymbolPair> FilterByVolume(
            List<SymbolPair> pairs,
            decimal minVolumeUsdt)
        {
            // Fetch tickers for volume data
            var spotTickers = GetSpotTickers()?
                .Where(t => !string.IsNullOrEmpty(t.Symbol))
                .ToDictionary(t => t.Symbol, t => t);

            var futuresTickers = GetFuturesTickers()?
                .Where(t => !string.IsNullOrEmpty(t.Symbol))
                .ToDictionary(t => t.Symbol, t => t);

            if (spotTickers == null && futuresTickers == null)
            {
                Log.Error("BinancePairMatcher.FilterByVolume(): Failed to fetch any tickers");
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
                    var tickers = symbol.SecurityType == SecurityType.CryptoFuture
                        ? futuresTickers
                        : spotTickers;

                    if (tickers?.TryGetValue(binanceSymbol, out var ticker) == true &&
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
                        // No ticker data available for this symbol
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

        /// <summary>
        /// Gets 24hr ticker statistics from Binance Spot API
        /// </summary>
        /// <returns>Array of PriceChangeStatistics or null on failure</returns>
        private static PriceChangeStatistics[] GetSpotTickers()
        {
            try
            {
                var client = new RestClient(SpotRestApiUrl);
                var request = new RestRequest("/api/v3/ticker/24hr", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK)
                {
                    Log.Error($"BinancePairMatcher.GetSpotTickers(): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return JsonConvert.DeserializeObject<PriceChangeStatistics[]>(response.Content);
            }
            catch (Exception ex)
            {
                Log.Error(ex, "BinancePairMatcher.GetSpotTickers(): Error fetching spot tickers");
                return null;
            }
        }

        /// <summary>
        /// Gets 24hr ticker statistics from Binance Futures API
        /// </summary>
        /// <returns>Array of PriceChangeStatistics or null on failure</returns>
        private static PriceChangeStatistics[] GetFuturesTickers()
        {
            try
            {
                var client = new RestClient(FuturesRestApiUrl);
                var request = new RestRequest("/fapi/v1/ticker/24hr", Method.GET);
                var response = client.Execute(request);

                if (response.StatusCode != HttpStatusCode.OK)
                {
                    Log.Error($"BinancePairMatcher.GetFuturesTickers(): Request failed: [{(int)response.StatusCode}] {response.StatusDescription}");
                    return null;
                }

                return JsonConvert.DeserializeObject<PriceChangeStatistics[]>(response.Content);
            }
            catch (Exception ex)
            {
                Log.Error(ex, "BinancePairMatcher.GetFuturesTickers(): Error fetching futures tickers");
                return null;
            }
        }
    }
}
