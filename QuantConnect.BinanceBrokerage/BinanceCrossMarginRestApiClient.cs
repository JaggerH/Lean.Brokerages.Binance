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
using System.Net;
using Newtonsoft.Json;
using RestSharp;
using QuantConnect.Brokerages.Binance.Converters;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Securities;
using QuantConnect.Util;
using Order = QuantConnect.Orders.Order;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance Cross Margin REST API implementation
    /// </summary>
    public class BinanceCrossMarginRestApiClient : BinanceBaseRestApiClient
    {
        /// <summary>
        /// The Api prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected override string ApiPrefix => "/sapi/v1/margin";

        /// <summary>
        /// The websocket prefix
        /// </summary>
        /// <remarks>Depends on SPOT,MARGIN, Futures trading</remarks>
        protected override string WsPrefix => "/sapi/v1";

        /// <summary>
        /// Ticker Price Change Statistics Endpoint
        /// </summary>
        protected override string TickerPriceChangeStatisticsEndpoint => "/api/v3/ticker/24hr";

        /// <summary>
        /// The user data stream endpoint
        /// </summary>
        protected override string UserDataStreamEndpoint => $"{WsPrefix}/userListenToken";

        /// <summary>
        /// Creates a new instance
        /// </summary>
        public BinanceCrossMarginRestApiClient(
            ISymbolMapper symbolMapper,
            ISecurityProvider securityProvider,
            string apiKey,
            string apiSecret,
            string restApiUrl,
            RateGate restRateLimiter
            )
            : base(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, restRateLimiter)
        {
        }

        protected override JsonConverter CreateAccountConverter() => new MarginAccountConverter();

        /// <summary>
        /// How much of one asset this account can borrow right now (<c>GET /sapi/v1/margin/maxBorrowable</c>,
        /// request weight 50 per asset).
        /// </summary>
        /// <remarks>
        /// The returned amount already accounts for the per-asset collateral haircut, the account's
        /// VIP borrow cap and the lending pool's remaining balance — none of which is computable
        /// from outside, which is why buying power is read from here rather than derived.
        /// THROWS on a failed request: a caller that reads a refusal as "can borrow nothing" would
        /// silently park the strategy, and one that reads it as unlimited would get orders rejected.
        /// </remarks>
        public virtual MaxBorrowable GetMaxBorrowable(string asset)
        {
            // Signed GET: Binance requires the parameters in the query string AND the signature
            // computed over that exact string. Signing inside ExecuteSignedGetRequest ensures
            // GetNonce() runs AFTER rate-limiter acquisition (and refreshes on HTTP 429 retries).
            var response = ExecuteSignedGetRequest(
                $"{ApiPrefix}/maxBorrowable",
                nonce => BuildMaxBorrowableQueryString(asset, nonce, RecvWindowMs));
            if (response.StatusCode != HttpStatusCode.OK)
            {
                throw new Exception($"BinanceCrossMarginRestApiClient.GetMaxBorrowable({asset}): request failed: " +
                    $"[{(int)response.StatusCode}] {response.StatusDescription}, Content: {response.Content}, " +
                    $"ErrorMessage: {response.ErrorMessage}");
            }

            return JsonConvert.DeserializeObject<MaxBorrowable>(response.Content);
        }

        internal static string BuildMaxBorrowableQueryString(
            string asset,
            long nonce,
            long recvWindow = DefaultRecvWindowMs) =>
            $"asset={Uri.EscapeDataString(asset)}&recvWindow={recvWindow.ToStringInvariant()}&timestamp={nonce.ToStringInvariant()}";

        protected override IDictionary<string, object> CreateOrderBody(Order order)
        {
            var body = base.CreateOrderBody(order);
            body["isisolated"] = "FALSE";
            body["sideEffectType"] = "MARGIN_BUY";

            return body;
        }

        public override bool SessionKeepAlive()
        {
            // Not used for global (cash/margin) spot
            _ = CreateListenKey();
            return true;
        }

        public override void StopSession()
        {
            // Not used for global (cash/margin) spot
        }
    }
}
