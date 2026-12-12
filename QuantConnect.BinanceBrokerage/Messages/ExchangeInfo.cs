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

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// Binance exchangeInfo response (spot /api/v3, USD-M /fapi/v1, COIN-M /dapi/v1 share the shape).
    /// https://github.com/binance-exchange/binance-official-api-docs/blob/master/rest-api.md#exchange-information
    /// </summary>
    public class ExchangeInfo
    {
        public ExchangeInfoSymbol[] Symbols { get; set; }
    }

    /// <summary>
    /// One symbol of an exchangeInfo response
    /// </summary>
    public class ExchangeInfoSymbol
    {
        [JsonProperty(PropertyName = "symbol")]
        public string Name { get; set; }

        public string Status { get; set; }
        public string BaseAsset { get; set; }
        public string QuoteAsset { get; set; }
        public string ContractType { get; set; }
        public int ContractSize { get; set; }

        public bool IsSpotTradingAllowed { get; set; }
        public bool IsMarginTradingAllowed { get; set; }

        /// <summary>
        /// Trading-rule filters (PRICE_FILTER / LOT_SIZE / MIN_NOTIONAL / NOTIONAL ...)
        /// https://github.com/binance-exchange/binance-official-api-docs/blob/master/rest-api.md#filters
        /// </summary>
        public JObject[] Filters { get; set; }

        public string[] Permissions { get; set; }
    }
}
