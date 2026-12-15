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
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using QuantConnect.Brokerages.Binance.Messages;

namespace QuantConnect.Brokerages.Binance.Converters
{
    /// <summary>
    /// Deserializes Binance Futures account payloads (<c>/fapi/v2/account</c> and <c>/dapi/v1/account</c>)
    /// into either <see cref="AccountInformation"/> (asset balances) or <see cref="FuturesAccountInformation"/>
    /// (asset balances, positions, and nullable account-level margin figures).
    /// </summary>
    public class FuturesAccountConverter : JsonConverter
    {
        public override bool CanConvert(Type objectType)
            => typeof(AccountInformation).IsAssignableFrom(objectType)
               || typeof(FuturesAccountInformation).IsAssignableFrom(objectType);

        /// <summary>Reads the JSON representation of the futures account data, balances, positions, and margin totals.</summary>
        /// <param name="reader">The <see cref="T:Newtonsoft.Json.JsonReader" /> to read from.</param>
        /// <param name="objectType">Type of the object.</param>
        /// <param name="existingValue">The existing value of object being read.</param>
        /// <param name="serializer">The calling serializer.</param>
        /// <returns>The object value.</returns>
        public override object ReadJson(JsonReader reader, Type objectType, object existingValue, JsonSerializer serializer)
        {
            if (reader.TokenType == JsonToken.Null)
            {
                return null;
            }

            JObject token = JObject.Load(reader);

            if (typeof(FuturesAccountInformation).IsAssignableFrom(objectType))
            {
                var assetsToken = Read(token, "assets");
                var positionsToken = Read(token, "positions");

                return new FuturesAccountInformation
                {
                    TotalMarginBalance = NullableDecimal(token, "totalMarginBalance"),
                    AvailableBalance = NullableDecimal(token, "availableBalance"),
                    TotalInitialMargin = NullableDecimal(token, "totalInitialMargin"),
                    TotalMaintMargin = NullableDecimal(token, "totalMaintMargin"),
                    TotalWalletBalance = NullableDecimal(token, "totalWalletBalance"),
                    TotalUnrealizedProfit = NullableDecimal(token, "totalUnrealizedProfit"),
                    UpdateTime = LongOrZero(token, "updateTime"),
                    Assets = assetsToken?.ToObject<List<FutureBalance>>() ?? new List<FutureBalance>(),
                    Positions = positionsToken?.ToObject<List<FuturePosition>>() ?? new List<FuturePosition>()
                };
            }

            var balances = Read(token, "assets")?.ToObject<FutureBalance[]>();
            if (balances == null)
            {
                throw new ArgumentException("assets parameter name is not specified.");
            }

            return new AccountInformation
            {
                Balances = balances
            };
        }

        private static JToken Read(JObject token, string name)
        {
            var value = token.GetValue(name, StringComparison.OrdinalIgnoreCase);
            return value == null || value.Type == JTokenType.Null ? null : value;
        }

        private static decimal? NullableDecimal(JObject token, string name)
        {
            var value = Read(token, name);
            if (value == null)
            {
                return null;
            }

            if (value.Type == JTokenType.String)
            {
                var raw = value.Value<string>();
                if (string.IsNullOrWhiteSpace(raw))
                {
                    return null;
                }
                return decimal.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed)
                    ? parsed
                    : null;
            }

            if (value.Type == JTokenType.Integer || value.Type == JTokenType.Float)
            {
                return value.Value<decimal>();
            }

            return null;
        }

        private static long LongOrZero(JObject token, string name)
        {
            var value = Read(token, name);
            if (value == null)
            {
                return 0L;
            }

            if (value.Type == JTokenType.Integer)
            {
                return value.Value<long>();
            }

            if (value.Type == JTokenType.String)
            {
                var raw = value.Value<string>();
                if (long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
                {
                    return parsed;
                }
            }

            return 0L;
        }

        public override void WriteJson(JsonWriter writer, object value, JsonSerializer serializer)
        {
            throw new NotImplementedException();
        }
    }
}
