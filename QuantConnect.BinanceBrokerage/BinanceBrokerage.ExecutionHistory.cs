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
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.TradingPairs;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// <see cref="IExecutionHistoryProvider"/> - "what actually filled at Binance between these two
    /// instants", asked of the exchange rather than derived from anything we already believe.
    /// </summary>
    public partial class BinanceBrokerage : IExecutionHistoryProvider
    {
        /// <summary>
        /// Every fill this account had at Binance in the window, for the symbols this run trades here.
        /// </summary>
        /// <remarks>
        /// WHY THIS EXISTS. Two callers need the same answer and neither can get it from the
        /// engine's own books: <c>ReconcilableBrokerageTransactionHandler.Reconcile</c> replays fills
        /// the websocket dropped, and the venue-recovery gate asks whether anything happened while we
        /// could not see the venue. Without this interface the gate's only alternative was comparing
        /// holdings - and <see cref="GetAccountHoldings"/> on spot falls through to
        /// <c>Brokerage.GetAccountHoldings(brokerageData, securities)</c>, which builds its answer out
        /// of <c>algorithm.Securities</c>. That comparison compares our belief with our belief and
        /// can never fail.
        ///
        /// TWO SHAPES, BECAUSE THE ENDPOINTS DIFFER - see
        /// <c>BinanceBaseRestApiClient.AccountTradesRequireSymbol</c>, where the measurement behind
        /// this is recorded. SPOT and MARGIN reject a symbol-less request (<c>-1102</c>), so they are
        /// asked one symbol at a time and carry a real blind spot. FUTURES answers for the whole
        /// account in one call, so it carries none. The per-symbol iteration is therefore NOT
        /// shared behaviour for the family; it belongs to the endpoints that force it.
        ///
        /// WHERE THE SPOT SYMBOL LIST COMES FROM. The only defensible source inside a brokerage is
        /// the run's own subscriptions: <c>_algorithm.Securities</c> filtered to this market and this
        /// security type, which is exactly the set this brokerage would accept an order for
        /// (<see cref="CanSubscribe"/>). Any wider source is a guess - enumerating the exchange's
        /// whole symbol list would be thousands of weighted requests per query, and the account's
        /// non-zero balances only reveal assets, not the pairs they were traded through.
        ///
        /// The spot blind spot is NOT silently swallowed: it is logged on every call and stated to
        /// the human through <see cref="DescribeExecutionHistoryCoverage"/>, so "no fills found" is
        /// never read as "nothing happened". Equally, it is not claimed where it does not exist -
        /// futures reports its own, different coverage.
        ///
        /// FAILURE IS RAISED, NOT FLATTENED. If any request fails the whole call throws. Returning
        /// the fills that did come back would report a partial history as a complete one, and the
        /// caller most in need of the truth - a gate deciding whether it is safe to resume - reads
        /// an empty or short list as "all clear".
        /// </remarks>
        /// <param name="startTimeUtc">Window start</param>
        /// <param name="endTimeUtc">Window end</param>
        /// <returns>Every fill found, ordered by time</returns>
        public List<ExecutionRecord> GetExecutionHistory(DateTime startTimeUtc, DateTime endTimeUtc)
        {
            var client = ApiClient;
            if (client == null)
            {
                // DQH-only construction: no credentials, no REST client. Said out loud rather than
                // thrown as a NullReferenceException, because the caller prints this reason to a
                // human who has to decide whether it is safe to resume trading here.
                throw new InvalidOperationException($"{nameof(BinanceBrokerage)}.{nameof(GetExecutionHistory)}: " +
                    "this instance has no authenticated REST client (it was built as a data-queue handler only), " +
                    "so it cannot be asked what filled at the account.");
            }

            var records = client.AccountTradesRequireSymbol
                ? GetExecutionHistoryPerSymbol(client, startTimeUtc, endTimeUtc)
                : GetExecutionHistoryForWholeAccount(client, startTimeUtc, endTimeUtc);

            return records.OrderBy(r => r.TimeUtc).ToList();
        }

        /// <summary>
        /// SPOT / MARGIN: one request per subscribed symbol, because the endpoint demands a symbol.
        /// </summary>
        private List<ExecutionRecord> GetExecutionHistoryPerSymbol(BinanceBaseRestApiClient client,
            DateTime startTimeUtc, DateTime endTimeUtc)
        {
            var symbols = GetExecutionHistorySymbols();
            if (symbols.Count == 0)
            {
                Log.Trace($"{nameof(BinanceBrokerage)}.{nameof(GetExecutionHistory)}(): no subscribed symbol belongs to " +
                    $"{MarketName}/{GetSupportedSecurityType()}, so there is nothing this account trade list can be asked about.");
                return new List<ExecutionRecord>();
            }

            var records = new List<ExecutionRecord>();
            foreach (var symbol in symbols)
            {
                var brokerageSymbol = _symbolMapper.GetBrokerageSymbol(symbol);
                foreach (var trade in client.GetAccountTrades(brokerageSymbol, startTimeUtc, endTimeUtc, symbol.SecurityType))
                {
                    records.Add(ToExecutionRecord(trade, symbol));
                }
            }

            Log.Trace($"{nameof(BinanceBrokerage)}.{nameof(GetExecutionHistory)}(): {records.Count} fill(s) between " +
                $"{startTimeUtc:O} and {endTimeUtc:O} across {symbols.Count} subscribed symbol(s) at {MarketName}. " +
                "A fill on a symbol this algorithm does not subscribe to cannot be seen from here.");

            return records;
        }

        /// <summary>
        /// FUTURES: one request for the whole account - no symbol list, and therefore no blind spot.
        /// </summary>
        /// <remarks>
        /// A fill can now arrive on a symbol this run never subscribed to, which is the entire point.
        /// When such a symbol cannot be mapped to a LEAN <see cref="Symbol"/>, the record is still
        /// emitted with a null symbol rather than dropped: dropping it would recreate, in this
        /// method, exactly the false "nothing happened" that asking the whole account was meant to
        /// remove. Downstream is built for it - the recovery gate cannot book an unattributed fill
        /// and stays blocked, which is the correct outcome for a fill nobody can place.
        /// </remarks>
        private List<ExecutionRecord> GetExecutionHistoryForWholeAccount(BinanceBaseRestApiClient client,
            DateTime startTimeUtc, DateTime endTimeUtc)
        {
            var records = new List<ExecutionRecord>();
            var unmapped = 0;

            foreach (var trade in client.GetAccountTrades(null, startTimeUtc, endTimeUtc))
            {
                var symbol = TryGetLeanSymbol(trade.Symbol, GetSupportedSecurityType());
                if (symbol == null)
                {
                    unmapped++;
                    Log.Error($"{nameof(BinanceBrokerage)}.{nameof(GetExecutionHistory)}(): fill {trade.ExecutionId} is on " +
                        $"'{trade.Symbol}', which does not map to a LEAN symbol. It is reported UNATTRIBUTED rather than " +
                        "dropped - a fill nobody can attribute must not read as no fill at all.");
                }
                records.Add(ToExecutionRecord(trade, symbol));
            }

            Log.Trace($"{nameof(BinanceBrokerage)}.{nameof(GetExecutionHistory)}(): {records.Count} fill(s) between " +
                $"{startTimeUtc:O} and {endTimeUtc:O} across the WHOLE account at {MarketName} " +
                $"(one symbol-less request; {unmapped} unattributed). This endpoint needs no symbol list, " +
                "so there is no fill it cannot see.");

            return records;
        }

        /// <summary>
        /// What a "no fills" answer from this brokerage covers. See
        /// <see cref="IExecutionHistoryProvider.DescribeExecutionHistoryCoverage"/>.
        /// </summary>
        public string DescribeExecutionHistoryCoverage()
        {
            if (ApiClient?.AccountTradesRequireSymbol == false)
            {
                return $"{MarketName} was asked for its whole account in a single request, so a fill on any " +
                    "symbol would have been seen - including symbols this algorithm does not subscribe to.";
            }

            var count = GetExecutionHistorySymbols().Count;
            return $"{MarketName} requires a symbol per request, so it was asked about the {count} symbol(s) this " +
                "algorithm subscribes there; a fill on a symbol it does not subscribe to cannot be seen by this check.";
        }

        /// <summary>
        /// The symbols the SPOT / MARGIN path can ask about: this run's subscriptions that belong to
        /// this brokerage. Ordered so a log of two consecutive calls is comparable.
        /// </summary>
        protected virtual List<Symbol> GetExecutionHistorySymbols()
        {
            var securities = _algorithm?.Securities;
            if (securities == null)
            {
                return new List<Symbol>();
            }

            return securities.Keys
                .Where(CanSubscribe)
                .OrderBy(s => s.Value, StringComparer.Ordinal)
                .ToList();
        }

        private ExecutionRecord ToExecutionRecord(Messages.AccountTrade trade, Symbol symbol)
        {
            var isBuyer = trade.IsBuyer;
            if (!isBuyer.HasValue)
            {
                // Direction is the one field a fill is useless without: unsigned, it would be
                // applied as a sell and flip a recovered position. Refuse rather than guess.
                throw new Exception($"BinanceBrokerage.GetExecutionHistory: fill {trade.ExecutionId} on " +
                    $"{symbol?.Value ?? trade.Symbol ?? "(unknown symbol)"} carried no side " +
                    "(neither 'isBuyer', 'buyer' nor 'side'), so its direction is unknown.");
            }

            return new ExecutionRecord
            {
                ExecutionId = trade.ExecutionId,
                Symbol = symbol,
                Quantity = isBuyer.Value ? trade.Quantity : -trade.Quantity,
                Price = trade.Price,
                TimeUtc = trade.TimeUtc,
                OrderId = trade.OrderId.ToStringInvariant(),
                // Binance's account trade list carries no client tag; the tag lives on the order,
                // not on its fills. Left null rather than filled with something invented.
                Tag = null,
                // Futures reports the fee negative, spot positive. Normalized to a positive cost so
                // consumers do not have to know which account type produced the record.
                Fee = Math.Abs(trade.Commission),
                FeeCurrency = trade.CommissionAsset
            };
        }
    }
}
