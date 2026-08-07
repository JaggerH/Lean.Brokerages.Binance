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
using Newtonsoft.Json;
using QuantConnect.Brokerages.Binance.Extensions;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// One historical fill as reported by Binance's account trade list:
    /// <c>GET /api/v3/myTrades</c> (spot), <c>GET /sapi/v1/margin/myTrades</c> (cross margin) and
    /// <c>GET /fapi/v1/userTrades</c> / <c>GET /dapi/v1/userTrades</c> (futures).
    /// </summary>
    /// <remarks>
    /// One type for all four because the payloads agree on everything this class reads except how
    /// they express the side. Spot and margin send <c>"isBuyer"</c>; futures sends <c>"buyer"</c>
    /// AND <c>"side"</c>. All three are mapped and <see cref="IsBuyer"/> picks whichever arrived,
    /// so an unmapped variant surfaces as <c>null</c> - a fill whose direction is unknown - instead
    /// of silently defaulting to "sell", which would flip the sign of a recovered position.
    /// </remarks>
    public class AccountTrade
    {
        /// <summary>Brokerage symbol, e.g. <c>BTCUSDT</c>.</summary>
        [JsonProperty("symbol")]
        public string Symbol { get; set; }

        /// <summary>Trade id. Unique per symbol, which is why <see cref="ExecutionId"/> pairs the two.</summary>
        [JsonProperty("id")]
        public long Id { get; set; }

        /// <summary>The exchange order id this fill belongs to.</summary>
        [JsonProperty("orderId")]
        public long OrderId { get; set; }

        /// <summary>Fill price.</summary>
        [JsonProperty("price")]
        public decimal Price { get; set; }

        /// <summary>Filled quantity, always positive; the side carries the sign.</summary>
        [JsonProperty("qty")]
        public decimal Quantity { get; set; }

        /// <summary>Fee charged for this fill. Futures reports it negative.</summary>
        [JsonProperty("commission")]
        public decimal Commission { get; set; }

        /// <summary>Asset the fee was charged in.</summary>
        [JsonProperty("commissionAsset")]
        public string CommissionAsset { get; set; }

        /// <summary>Fill time, Unix milliseconds.</summary>
        [JsonProperty("time")]
        public long Time { get; set; }

        /// <summary>Spot / margin side flag.</summary>
        [JsonProperty("isBuyer")]
        public bool? SpotIsBuyer { get; set; }

        /// <summary>Futures side flag.</summary>
        [JsonProperty("buyer")]
        public bool? FuturesIsBuyer { get; set; }

        /// <summary>Futures side as text (<c>BUY</c> / <c>SELL</c>).</summary>
        [JsonProperty("side")]
        public string Side { get; set; }

        /// <summary>
        /// True for a buy, false for a sell, null when the payload carried no side at all.
        /// </summary>
        public bool? IsBuyer
        {
            get
            {
                if (SpotIsBuyer.HasValue)
                {
                    return SpotIsBuyer.Value;
                }
                if (FuturesIsBuyer.HasValue)
                {
                    return FuturesIsBuyer.Value;
                }
                if (string.Equals(Side, "BUY", StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
                if (string.Equals(Side, "SELL", StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
                return null;
            }
        }

        /// <summary>
        /// Stable identifier for this fill. Binance's trade id is unique per symbol only, so the
        /// symbol is part of the key - two venues' or two symbols' trade 41 must not dedupe against
        /// each other in <c>ReconcilableBrokerageTransactionHandler</c>.
        /// </summary>
        /// <remarks>
        /// Built by <see cref="BinanceFillExtensions.QualifyExecutionId"/>, which the websocket
        /// fill path calls too. Do not inline the format here: the two paths report the same fill
        /// and dedupe by string equality, so a spelling that lives in two places will drift and
        /// every websocket fill will be replayed by reconciliation.
        /// </remarks>
        public string ExecutionId => BinanceFillExtensions.QualifyExecutionId(Symbol, Id.ToStringInvariant());

        /// <summary>Fill time as UTC.</summary>
        public DateTime TimeUtc => QuantConnect.Time.UnixMillisecondTimeStampToDateTime(Time);
    }
}
