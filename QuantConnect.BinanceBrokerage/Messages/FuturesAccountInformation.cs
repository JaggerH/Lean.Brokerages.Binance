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

using System.Collections.Generic;
using Newtonsoft.Json;
using QuantConnect.Brokerages.Binance.Converters;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// Account snapshot from <c>GET /fapi/v2/account</c> (USD-M Futures) or
    /// <c>GET /dapi/v1/account</c> (Coin-M Futures). Account-level margin figures are nullable
    /// so writers can distinguish "venue reported 0" (e.g. a flat or empty USD-M account) from
    /// "venue did not report this field" (e.g. Coin-M or minimal/legacy payloads).
    /// </summary>
    [JsonConverter(typeof(FuturesAccountConverter))]
    public class FuturesAccountInformation
    {
        [JsonProperty("totalMarginBalance")]
        public decimal? TotalMarginBalance { get; set; }

        [JsonProperty("availableBalance")]
        public decimal? AvailableBalance { get; set; }

        [JsonProperty("totalInitialMargin")]
        public decimal? TotalInitialMargin { get; set; }

        [JsonProperty("totalMaintMargin")]
        public decimal? TotalMaintMargin { get; set; }

        [JsonProperty("totalWalletBalance")]
        public decimal? TotalWalletBalance { get; set; }

        [JsonProperty("totalUnrealizedProfit")]
        public decimal? TotalUnrealizedProfit { get; set; }

        [JsonProperty("updateTime")]
        public long UpdateTime { get; set; }

        public List<FutureBalance> Assets { get; set; }
        public List<FuturePosition> Positions { get; set; }
    }

    public class FuturePosition
    {
        public string Symbol { get; set; }
        public decimal PositionAmt { get; set; }
        public decimal EntryPrice { get; set; }
    }
}
