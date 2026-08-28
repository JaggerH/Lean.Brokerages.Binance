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
using System.Linq;
using Newtonsoft.Json;
using QuantConnect.ToolBox;
using System.Collections.Generic;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Securities;

namespace QuantConnect.Brokerages.Binance.ToolBox
{
    /// <summary>
    /// Binance implementation of <see cref="IExchangeInfoDownloader"/>
    /// </summary>
    public class BinanceExchangeInfoDownloader : IExchangeInfoDownloader
    {
        private const string _binanceFutureCryptoApiEndpoint = "https://fapi.binance.com/fapi";
        private const string _binanceFutureCoinApiEndpoint = "https://dapi.binance.com/dapi";
        private const string _binanceApiEndpoint = "https://api.binance.com";
        private const string _binanceUsApiEndpoint = "https://api.binance.us";
        private readonly string _restApiHost;

        /// <summary>
        /// Market name
        /// </summary>
        public string Market { get; }


        public BinanceExchangeInfoDownloader(string market)
        {
            Market = market;
            _restApiHost = market.Equals(QuantConnect.Market.Binance, StringComparison.OrdinalIgnoreCase)
                ? _binanceApiEndpoint
                : _binanceUsApiEndpoint;
        }

        /// <summary>
        /// Pulling data from a remote source
        /// </summary>
        /// <remarks>
        /// FORK: parsing lives in <see cref="BinanceExchangeInfoParser"/> (main project), shared with the
        /// brokerage's Connect()-time sync. This class only fetches the PRODUCTION hosts and formats csv.
        /// </remarks>
        /// <returns>Enumerable of exchange info</returns>
        public IEnumerable<string> Get()
        {
            var spot = JsonConvert.DeserializeObject<ExchangeInfo>(
                QuantConnect.Extensions.DownloadData($"{_restApiHost}/api/v3/exchangeInfo"));
            foreach (var row in BinanceExchangeInfoParser.ParseSpot(Market, spot))
            {
                yield return ToCsv(row);
            }

            if (Market == QuantConnect.Market.Binance)
            {
                foreach (var endpoint in new[] { _binanceFutureCryptoApiEndpoint, _binanceFutureCoinApiEndpoint })
                {
                    var futures = JsonConvert.DeserializeObject<ExchangeInfo>(
                        QuantConnect.Extensions.DownloadData($"{endpoint}/v1/exchangeInfo"));
                    foreach (var row in BinanceExchangeInfoParser.ParseFutures(Market, futures))
                    {
                        yield return ToCsv(row);
                    }
                }
            }
        }

        private static string ToCsv(KeyValuePair<SecurityDatabaseKey, SymbolProperties> row)
        {
            // SymbolProperties.ToString() is the csv row format (it is what ExchangeInfoUpdater uses
            // to re-emit retained rows), so both paths write identical shapes.
            return $"{row.Key.Market},{row.Key.Symbol},{row.Key.SecurityType.ToLower()},{row.Value}";
        }
    }
}
