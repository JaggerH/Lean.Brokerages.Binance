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
using QuantConnect.Brokerages.Binance.Enums;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Orders.Ledger;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance Brokerage - <see cref="IClientOrderIdQuery"/>.
    ///
    /// Backs order-ledger convergence: resolving intents that were written locally but never got
    /// an ack (send timed out, or the process died mid-request). Delegates the actual REST call
    /// and response interpretation to <see cref="BinanceBaseRestApiClient.QueryOrderByClientOrderId"/>
    /// — this partial only owns the pieces that need <see cref="_symbolMapper"/> (mapping the LEAN
    /// symbol to Binance's brokerage symbol) and the try/catch around the whole thing.
    /// </summary>
    public partial class BinanceBrokerage
    {
        /// <summary>
        /// See <see cref="IClientOrderIdQuery.QueryByClientOrderId"/>. Never throws — any exception
        /// (symbol mapping failure for a ticker this run cannot map, a null <see cref="ApiClient"/>
        /// when this instance was never connected, transport failure, malformed response, anything)
        /// is caught and turned into <see cref="ClientOrderIdQueryOutcome.QueryFailed"/>, because
        /// this is called from recovery and from a once-a-minute reconcile loop and must never abort
        /// convergence for the rest of the batch.
        /// </summary>
        public ClientOrderIdQueryResult QueryByClientOrderId(QuantConnect.Symbol symbol, string clientOrderId)
        {
            if (string.IsNullOrEmpty(clientOrderId))
            {
                return ClientOrderIdQueryResult.QueryFailed("clientOrderId must not be null or empty");
            }

            if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
            {
                // Cross margin routes this query to GET /sapi/v1/margin/order, and every NotFound
                // rule the base client applies (-2013, -2026, the 3-day / 90-day retention bounds)
                // was verified against the spot and futures interfaces only - there is no local
                // mirror of the margin interface to check them against. NotFound is the one answer
                // the ledger turns into an irreversible Dead, so on the unverified interface the
                // query refuses to give it: QueryFailed keeps the intent alive and alarming, which
                // is the conservative direction. Lift this only after docs/api gains the margin
                // order endpoint and the three rules above are re-checked against it.
                return ClientOrderIdQueryResult.QueryFailed(
                    "cross-margin order lookup (/sapi/v1/margin/order) has no verified NotFound semantics; refusing to answer NotFound on it");
            }

            try
            {
                var brokerageSymbol = _symbolMapper.GetBrokerageSymbol(symbol);
                return ApiClient.QueryOrderByClientOrderId(brokerageSymbol, clientOrderId, symbol.SecurityType);
            }
            catch (Exception ex)
            {
                var reason = $"Exception querying Binance for clOrdId {clientOrderId}: {ex.Message}";
                Log.Error($"BinanceBrokerage.QueryByClientOrderId(): {reason}");
                return ClientOrderIdQueryResult.QueryFailed(reason);
            }
        }
    }
}
