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

namespace QuantConnect.Brokerages.Binance.Messages
{
#pragma warning disable 1591

    public class AccountInformation
    {
        public BalanceEntry[] Balances { get; set; }

        /// <summary>
        /// Account-level fields of <c>GET /sapi/v1/margin/account</c> (cross margin). Every other
        /// account endpoint leaves them at their defaults, so a default here means "this account
        /// type does not report it", not "zero" — <c>BorrowEnabled == false</c> in particular is
        /// only meaningful on a cross-margin reply.
        /// </summary>
        public bool BorrowEnabled { get; set; }

        /// <summary>Ratio, not a rate: total asset value / total liability. Falls toward the liquidation line (1.1).</summary>
        public decimal MarginLevel { get; set; }

        /// <summary>Same shape as <see cref="MarginLevel"/> but computed on haircut collateral value.</summary>
        public decimal CollateralMarginLevel { get; set; }

        /// <summary>Collateral value after per-asset haircuts, quoted in USDT.</summary>
        public decimal TotalCollateralValueInUSDT { get; set; }

        /// <summary>Net account value expressed in BTC.</summary>
        public decimal TotalNetAssetOfBtc { get; set; }

        /// <summary>Borrowed value expressed in BTC.</summary>
        public decimal TotalLiabilityOfBtc { get; set; }

        /// <summary>Margin account tier, e.g. <c>MARGIN_1</c>.</summary>
        public string AccountType { get; set; }
    }

#pragma warning restore 1591
}
