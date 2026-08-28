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
using QuantConnect.Brokerages.Binance.ToolBox.Models;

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
        /// <returns>Enumerable of exchange info</returns>
        public IEnumerable<string> Get()
        {
            var data = QuantConnect.Extensions.DownloadData($"{_restApiHost}/api/v3/exchangeInfo");

            foreach (var symbol in JsonConvert.DeserializeObject<ExchangeInfo>(data).Symbols)
            {
                if (!symbol.IsSpotTradingAllowed && !symbol.IsMarginTradingAllowed)
                {
                    // exclude derivatives
                    continue;
                }

                var priceFilter = symbol.Filters
                    .First(f => f.GetValue("filterType").ToString() == "PRICE_FILTER")
                    .GetValue("tickSize").ToObject<decimal>().NormalizeToStr();

                var lotFilter = symbol.Filters
                    .First(f => f.GetValue("filterType").ToString() == "LOT_SIZE");
                var stepSize = lotFilter.GetValue("stepSize").ToObject<decimal>().NormalizeToStr();
                // FORK: LOT_SIZE.minQty is a second, independent floor (quantity, not notional).
                // It goes to the 13th column minimum_order_quantity; see the futures branch.
                var minQty = lotFilter.GetValue("minQty").ToObject<decimal>().NormalizeToStr();

                var minNotional = symbol.Filters
                    .First(f => f.GetValue("filterType").ToString() == "MIN_NOTIONAL" || f.GetValue("filterType").ToString() == "NOTIONAL");
                var minOrderSize = minNotional.GetValue("minNotional").ToObject<decimal>().NormalizeToStr();

                yield return $"{Market.ToLowerInvariant()},{symbol.Name},crypto,{symbol.Name},{symbol.QuoteAsset},1,{priceFilter},{stepSize},{symbol.Name},{minOrderSize},1,1,{minQty}";
            }

            if(Market == QuantConnect.Market.Binance)
            {
                foreach (var endpoint in new[] { _binanceFutureCryptoApiEndpoint, _binanceFutureCoinApiEndpoint })
                {
                    var futureData = QuantConnect.Extensions.DownloadData($"{endpoint}/v1/exchangeInfo");

                    foreach (var symbol in JsonConvert.DeserializeObject<ExchangeInfo>(futureData).Symbols)
                    {
                        if (!symbol.ContractType.Equals("PERPETUAL", StringComparison.InvariantCultureIgnoreCase))
                        {
                            continue;
                        }

                        var priceFilter = symbol.Filters
                            .First(f => f.GetValue("filterType").ToString() == "PRICE_FILTER")
                            .GetValue("tickSize").ToObject<decimal>().NormalizeToStr();

                        var lotFilter = symbol.Filters
                            .First(f => f.GetValue("filterType").ToString() == "LOT_SIZE");
                        var stepSize = lotFilter.GetValue("stepSize").ToObject<decimal>().NormalizeToStr();
                        // FORK: LOT_SIZE.minQty. Binance enforces it alongside MIN_NOTIONAL, and the
                        // two are NOT redundant: 717/718 USD-M contracts have minQty == stepSize (so
                        // lot rounding happened to satisfy it), but ALLUSDT has minQty=10/stepSize=1,
                        // and COIN-M has minQty=1 with no notional filter at all. The venue rejects on
                        // whichever floor is stricter, so the model needs both.
                        var minQty = lotFilter.GetValue("minQty").ToObject<decimal>().NormalizeToStr();

                        var contractSize = 1;
                        if (symbol.ContractSize != 0)
                        {
                            // Coin-Margined futures have a contract multiplier of 100 or 10
                            // USDT margined futures do not have a contract multiplier
                            contractSize = symbol.ContractSize;
                        }

                        // FORK: emit minimum_order_size for futures too. It was simply missing -
                        // every USD-M contract carries MIN_NOTIONAL (measured 2026-08-28: 882/882),
                        // yet the row stopped at market_ticker, so BinanceBrokerageModel read a null
                        // minimum and reported "no floor": any dust order passed the pre-order
                        // self-check and got rejected by the venue.
                        //
                        // Two differences from the spot branch above, both load-bearing:
                        //   1. the futures filter names the value "notional"; spot names it
                        //      "minNotional" - same filterType, different field.
                        //   2. COIN-M (dapi) carries NO MIN_NOTIONAL filter at all (measured: 30/30
                        //      contracts), so this must not use First(). Absent -> empty column,
                        //      which the model reads as "unknown", not as "zero".
                        var futuresNotional = symbol.Filters
                            .FirstOrDefault(f => f.GetValue("filterType").ToString() == "MIN_NOTIONAL" || f.GetValue("filterType").ToString() == "NOTIONAL");
                        var futuresMinOrderSize = string.Empty;
                        if (futuresNotional != null)
                        {
                            var notionalValue = futuresNotional.GetValue("notional") ?? futuresNotional.GetValue("minNotional");
                            if (notionalValue != null)
                            {
                                futuresMinOrderSize = notionalValue.ToObject<decimal>().NormalizeToStr();
                            }
                        }

                        yield return $"{Market.ToLowerInvariant()},{symbol.Name.RemoveFromEnd("_PERP")},cryptofuture,{symbol.Name},{symbol.QuoteAsset},{contractSize},{priceFilter},{stepSize},{symbol.Name},{futuresMinOrderSize},1,1,{minQty}";
                    }
                }
            }
        }
    }
}
