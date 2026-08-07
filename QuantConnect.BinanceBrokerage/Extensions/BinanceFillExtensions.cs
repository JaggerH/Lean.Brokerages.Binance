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

namespace QuantConnect.Brokerages.Binance.Extensions;

/// <summary>
/// The single place a Binance fill gets its identity. Both paths that report a fill call this and
/// nothing else builds the string.
/// </summary>
public static class BinanceFillExtensions
{
    /// <summary>
    /// Builds the ExecutionId LEAN dedupes fills by, qualified with the brokerage symbol.
    /// </summary>
    /// <remarks>
    /// TWO PATHS REPORT THE SAME FILL and they must spell it identically: the user data stream
    /// (<c>BinanceBrokerage.OnFillOrder</c>, field <c>t</c>) and the account trade list
    /// (<see cref="Messages.AccountTrade.ExecutionId"/>, field <c>id</c>).
    /// <c>ReconcilableBrokerageTransactionHandler.IsInLocalOrderEvents</c> compares the two by
    /// plain string equality; one character of disagreement and every websocket fill reads as
    /// missing and gets replayed - the position doubles, silently, on every single fill. That is
    /// exactly what happened before the websocket path called this: it set no ExecutionId at all.
    ///
    /// WHY THE SYMBOL IS PART OF THE KEY: a Binance trade id is a per-symbol sequence, not a
    /// global one, and LEAN dedupes across the whole account (and, through
    /// <c>CompositeBrokerage.GetExecutionHistory</c>, across venues). Bare, BTCUSDT trade 41 would
    /// dedupe against ETHUSDT trade 41 and a genuine fill would be dropped without a word. OKX
    /// qualifies its ids the same way for the same reason.
    ///
    /// The symbol is Binance's own (<c>BTCUSDT</c>), NOT the LEAN <see cref="Symbol"/> - the
    /// account trade list only ever knows the brokerage spelling, so that is the spelling both
    /// sides have to use.
    /// </remarks>
    /// <param name="brokerageSymbol">Binance symbol, e.g. <c>BTCUSDT</c></param>
    /// <param name="tradeId">Binance trade id. <c>-1</c> / empty means "this report is not a
    /// trade" (a NEW or CANCELED executionReport carries <c>"t": -1</c>) and yields no id:
    /// emitting <c>BTCUSDT--1</c> would make every cancel on a symbol look like one already-booked
    /// fill.</param>
    /// <returns>The qualified execution id, or null when the report identifies no execution</returns>
    public static string QualifyExecutionId(string brokerageSymbol, string tradeId)
    {
        if (string.IsNullOrEmpty(tradeId) || tradeId == "-1" || tradeId == "0")
        {
            return null;
        }

        return string.IsNullOrEmpty(brokerageSymbol) ? tradeId : $"{brokerageSymbol}-{tradeId}";
    }
}
