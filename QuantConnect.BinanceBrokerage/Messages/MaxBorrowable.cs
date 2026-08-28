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

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// Reply of <c>GET /sapi/v1/margin/maxBorrowable?asset=</c>.
    /// </summary>
    /// <remarks>
    /// <see cref="Amount"/> is what the account can borrow of this asset RIGHT NOW: the exchange has
    /// already applied the per-asset collateral haircut, the account's VIP borrow cap, and how much
    /// of the lending pool is left. That is why nothing here is recomputed locally — the haircut
    /// table changes without notice and the pool balance is not observable from outside.
    /// <see cref="BorrowLimit"/> is the account-tier ceiling, which is generally the larger number.
    /// </remarks>
    public class MaxBorrowable
    {
        /// <summary>How much of the asset can actually be borrowed at this moment.</summary>
        [JsonProperty("amount")]
        public decimal Amount { get; set; }

        /// <summary>The account tier's borrow ceiling for this asset.</summary>
        [JsonProperty("borrowLimit")]
        public decimal BorrowLimit { get; set; }
    }
}
