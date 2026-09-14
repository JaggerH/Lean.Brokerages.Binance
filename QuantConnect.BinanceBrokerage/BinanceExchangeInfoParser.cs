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
using System.Linq;
using Newtonsoft.Json.Linq;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Securities;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// FORK: turns a Binance exchangeInfo response into <see cref="SymbolProperties"/> rows.
    /// One parser feeds two consumers: the brokerage syncs these into the in-memory database at
    /// <c>Connect()</c> (live: the exchange is authoritative), and the ToolBox writes them to the
    /// csv (backtest snapshot). Keeping a single parser is what stops the two from drifting.
    /// </summary>
    /// <remarks>
    /// Column conventions this venue uses (they differ per venue - see docs/brokerage-architecture.md):
    ///   lot_size               = LOT_SIZE.stepSize (a step, NOT a floor)
    ///   minimum_order_size     = MIN_NOTIONAL / NOTIONAL in quote currency (spot names the field
    ///                            "minNotional", futures name it "notional"; COIN-M has no such filter)
    ///   minimum_order_quantity = LOT_SIZE.minQty - the second, independent floor. 717/718 USD-M
    ///                            contracts have minQty == stepSize, ALLUSDT has 10 vs 1, COIN-M has
    ///                            minQty=1 with no notional filter. Both floors are enforced by the venue.
    /// </remarks>
    public static class BinanceExchangeInfoParser
    {
        /// <summary>
        /// Spot rows (<see cref="SecurityType.Crypto"/>). Derivative-only symbols are skipped.
        /// </summary>
        /// <param name="market">Lean market name (binance / binanceus)</param>
        /// <param name="info">/api/v3/exchangeInfo response</param>
        public static IEnumerable<KeyValuePair<SecurityDatabaseKey, SymbolProperties>> ParseSpot(string market, ExchangeInfo info)
        {
            foreach (var symbol in info?.Symbols ?? Array.Empty<ExchangeInfoSymbol>())
            {
                if (!symbol.IsSpotTradingAllowed && !symbol.IsMarginTradingAllowed)
                {
                    continue;
                }

                var tickSize = Filter(symbol, "PRICE_FILTER")?.Value<decimal?>("tickSize");
                var lot = Filter(symbol, "LOT_SIZE");
                var stepSize = lot?.Value<decimal?>("stepSize");
                if (tickSize == null || stepSize == null || stepSize <= 0)
                {
                    continue;
                }

                var properties = new SymbolProperties(
                    description: symbol.Name,
                    quoteCurrency: symbol.QuoteAsset,
                    contractMultiplier: 1m,
                    minimumPriceVariation: tickSize.Value.Normalize(),
                    lotSize: stepSize.Value.Normalize(),
                    marketTicker: symbol.Name,
                    minimumOrderSize: MinNotional(symbol)?.Normalize(),
                    minimumOrderQuantity: lot.Value<decimal?>("minQty")?.Normalize());

                yield return new KeyValuePair<SecurityDatabaseKey, SymbolProperties>(
                    new SecurityDatabaseKey(market.ToLowerInvariant(), symbol.Name, SecurityType.Crypto), properties);
            }
        }

        /// <summary>
        /// Perpetual rows (<see cref="SecurityType.CryptoFuture"/>) from a USD-M (/fapi) or COIN-M (/dapi)
        /// exchangeInfo. Dated deliverables are skipped; the Lean symbol drops the <c>_PERP</c> suffix.
        /// Both perpetual kinds count: crypto (<c>PERPETUAL</c>) and TradFi — stock, index, commodity
        /// (<c>TRADIFI_PERPETUAL</c>, <c>underlyingType</c> EQUITY/INDEX/COMMODITY). Matching only the
        /// first silently drops every stock perpetual from the contract table.
        /// </summary>
        public static IEnumerable<KeyValuePair<SecurityDatabaseKey, SymbolProperties>> ParseFutures(string market, ExchangeInfo info)
        {
            foreach (var symbol in info?.Symbols ?? Array.Empty<ExchangeInfoSymbol>())
            {
                if (!IsPerpetual(symbol.ContractType))
                {
                    continue;
                }

                var tickSize = Filter(symbol, "PRICE_FILTER")?.Value<decimal?>("tickSize");
                var lot = Filter(symbol, "LOT_SIZE");
                var stepSize = lot?.Value<decimal?>("stepSize");
                if (tickSize == null || stepSize == null || stepSize <= 0)
                {
                    continue;
                }

                // COIN-M contracts carry a size (100 USD for BTC, 10 USD otherwise); USD-M report 0.
                var contractSize = symbol.ContractSize != 0 ? symbol.ContractSize : 1;

                var properties = new SymbolProperties(
                    description: symbol.Name,
                    quoteCurrency: symbol.QuoteAsset,
                    contractMultiplier: contractSize,
                    minimumPriceVariation: tickSize.Value.Normalize(),
                    lotSize: stepSize.Value.Normalize(),
                    marketTicker: symbol.Name,
                    minimumOrderSize: MinNotional(symbol)?.Normalize(),
                    minimumOrderQuantity: lot.Value<decimal?>("minQty")?.Normalize());

                yield return new KeyValuePair<SecurityDatabaseKey, SymbolProperties>(
                    new SecurityDatabaseKey(market.ToLowerInvariant(), symbol.Name.RemoveFromEnd("_PERP"), SecurityType.CryptoFuture),
                    properties);
            }
        }

        private static JObject Filter(ExchangeInfoSymbol symbol, string filterType)
        {
            return symbol.Filters?.FirstOrDefault(f => f.Value<string>("filterType") == filterType);
        }

        /// <summary>
        /// True for the two perpetual contract types Binance publishes: <c>PERPETUAL</c> (crypto) and
        /// <c>TRADIFI_PERPETUAL</c> (stock / index / commodity, the TradFi tab). Dated contracts
        /// (<c>CURRENT_QUARTER</c>, <c>NEXT_QUARTER</c>) are not.
        /// </summary>
        public static bool IsPerpetual(string contractType)
        {
            return string.Equals(contractType, "PERPETUAL", StringComparison.InvariantCultureIgnoreCase)
                || string.Equals(contractType, "TRADIFI_PERPETUAL", StringComparison.InvariantCultureIgnoreCase);
        }

        /// <summary>
        /// Spot: MIN_NOTIONAL / NOTIONAL with "minNotional"; futures: "notional". COIN-M: no filter -> null,
        /// which the model reads as "no notional floor" (the minQty floor still applies).
        /// </summary>
        private static decimal? MinNotional(ExchangeInfoSymbol symbol)
        {
            var filter = symbol.Filters?.FirstOrDefault(f =>
            {
                var type = f.Value<string>("filterType");
                return type == "MIN_NOTIONAL" || type == "NOTIONAL";
            });
            if (filter == null)
            {
                return null;
            }
            return filter.Value<decimal?>("notional") ?? filter.Value<decimal?>("minNotional");
        }
    }
}
