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

using QuantConnect.Orders;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance utility methods
    /// </summary>
    public partial class BinanceBrokerage
    {
        internal static OrderStatus ConvertOrderStatus(string raw)
        {
            return ConvertOrderStatus(raw, out _);
        }

        internal static OrderStatus ConvertOrderStatus(string raw, out string message)
        {
            message = null;
            switch (raw.LazyToUpper())
            {
                case "NEW":
                    return OrderStatus.Submitted;

                case "PARTIALLY_FILLED":
                    return OrderStatus.PartiallyFilled;

                case "FILLED":
                    return OrderStatus.Filled;

                case "PENDING_CANCEL":
                    return OrderStatus.CancelPending;

                case "CANCELED":
                    return OrderStatus.Canceled;

                // docs/api/spot/enums.md:57 —「The order was expired by the exchange due to STP」.
                // The exchange took our order off the book; that is a cancel, not an invalid order.
                // Without this case the status maps to OrderStatus.None, whose IsClosed() is false,
                // so OnFillOrder never writes RecordClosed and the ledger entry stays Acked forever.
                // The query path (BinanceBaseRestApiClient.ClientOrderIdQuery) already treats this
                // status as terminal — the two paths must agree.
                case "EXPIRED_IN_MATCH":
                    message = "The order was expired by the exchange due to self-trade prevention (STP).";
                    return OrderStatus.Canceled;

                case "REJECTED":
                    return OrderStatus.Invalid;
                case "EXPIRED":
                    message = "The order has expired.";
                    return OrderStatus.Invalid;
                default:
                    return OrderStatus.None;
            }
        }
    }
}
