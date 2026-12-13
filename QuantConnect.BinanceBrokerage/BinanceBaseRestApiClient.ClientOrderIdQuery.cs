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
using System.Linq;
using System.Net;
using Newtonsoft.Json;
using QuantConnect.Logging;
using QuantConnect.Orders.Ledger;
using QuantConnect.Securities;
using RestSharp;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance REST API client - <c>IClientOrderIdQuery</c> support.
    ///
    /// Backs order-ledger convergence: resolving intents that were written locally but never got
    /// an ack (send timed out, or the process died mid-request). GET /order (spot: /api/v3/order,
    /// futures: /fapi/v1/order — same "order" path segment under <see cref="ApiPrefix"/>) is the
    /// only Binance endpoint that answers "do you have an order with this clientOrderId".
    ///
    /// Do NOT switch this to GET /fapi/v1/openOrder (futures) — it only reports orders that are
    /// still resting on the book, and returns "Order does not exist" for anything already
    /// filled or canceled. Using it here would misreport a filled order as NotFound and write a
    /// terminal state for an intent that actually executed.
    /// </summary>
    public abstract partial class BinanceBaseRestApiClient
    {
        /// <summary>
        /// Binance error code for "order does not exist". Source: docs/api/spot/errors.md:335-336
        /// ("### -2013 NO_SUCH_ORDER" / "* Order does not exist."). The same file's header
        /// (docs/api/spot/errors.md:3-4: "Codes are universal, but messages can vary.") is why this
        /// is treated as authoritative for the futures endpoint too, even though there is no
        /// separate futures error-code mirror in this repo — futures shares the same code
        /// namespace, only the message text can differ.
        /// </summary>
        internal const int NoSuchOrderCode = -2013;

        /// <summary>
        /// Binance error code for "order was archived" — folded into <c>NotFound</c> alongside
        /// <see cref="NoSuchOrderCode"/>. Source: docs/api/spot/errors.md:347-348
        /// ("### -2026 ORDER_ARCHIVED" / "Order was canceled or expired with no executed qty over
        /// 90 days ago and has been archived.").
        ///
        /// Be clear about what this fold-in is and is not. -2026 says the venue DID once have this
        /// order — the opposite direction from <c>Dead</c>, which means "confirmed it never reached
        /// the venue". It agrees with -2013 on one thing only, that the order never moved money.
        /// What makes returning NotFound safe here is not the code's semantics but the caller's
        /// retention window: -2026 cannot appear until the order is 90 days old, and the Engine's
        /// retention window for the binance/binanceus venues is 3 days
        /// (<c>Engine/TransactionHandlers/OrderLedgerConvergence.cs</c>,
        /// <c>VenueNotFoundRetention</c>), so this NotFound always lands past retention and the
        /// Engine writes no terminal state from it.
        ///
        /// That is a real dependency, not a coincidence to be tidied away: **if anyone raises those
        /// retention values to 90 days or more, this fold-in starts writing Dead for orders that
        /// demonstrably reached the exchange.** The reverse pointer lives next to the numbers.
        ///
        /// Folding it in is still worth it in itself — it costs nothing today and keeps an aged
        /// intent from sitting on QueryFailed/retry forever — but note that a past-retention
        /// NotFound does not converge either, so this buys ordering and clarity, not convergence.
        /// </summary>
        internal const int OrderArchivedCode = -2026;

        /// <summary>
        /// Order "status" values that mean the order is done moving. Source: docs/api/spot/enums.md
        /// ("Order status (status)" table) — FILLED, CANCELED, REJECTED, EXPIRED, EXPIRED_IN_MATCH
        /// are documented there as the terminal values, with NEW / PENDING_NEW / PARTIALLY_FILLED /
        /// PENDING_CANCEL left non-terminal. There is no separate futures status enum in the local
        /// mirror; EXPIRED_IN_MATCH is spot-only (self-trade prevention) and simply never appears on
        /// a futures response, so including it here for both is harmless.
        ///
        /// EXPIRED on a Futures conditional order (STOP / STOP_MARKET) needs a caveat the terminal
        /// bit alone does not carry: when the stop trigger fires, the trigger order itself is
        /// consumed and its own record goes EXPIRED even though the resulting position order is very
        /// much alive under a DIFFERENT order id / clientOrderId (see the WS handling for exactly
        /// this in BinanceBrokerage.Messaging.cs's ExecutionAction switch, case "EXPIRED" guarded on
        /// OrderType STOP/STOP_MARKET with ExpiredReason == None). IsTerminal here answers only
        /// "has THIS clientOrderId's order entry stopped moving" — which is true, that entry really
        /// is done — not "is the strategy's position/order lineage closed downstream of it". A
        /// caller convergent on a STOP intent's EXPIRED must not assume the position never happened.
        /// </summary>
        private static readonly string[] TerminalOrderStatuses =
        {
            "FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"
        };

        /// <summary>
        /// Every "status" value <c>GET {ApiPrefix}/order</c> is documented to return, terminal or
        /// not (see <see cref="TerminalOrderStatuses"/> for the terminal subset and its source).
        /// Used only to flag values this method has never seen before — see the fallback branch in
        /// <see cref="InterpretOrderQueryResponse"/>.
        /// </summary>
        private static readonly string[] KnownOrderStatuses =
        {
            "NEW", "PENDING_NEW", "PARTIALLY_FILLED", "PENDING_CANCEL",
            "FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"
        };

        // Binance's queryOrder retention window, recorded here as a comment on purpose.
        //
        // Source: docs/api/futures/usdm-rest-api.yaml:10713-10716 (queryOrder description) —
        // "These orders will not be found: order status is CANCELED or EXPIRED AND order has NO
        // filled trade AND created time + 3 days < current time" OR "order create time + 90 days
        // < current time". Anyone reasoning about "is it safe to treat an aged, unfilled
        // cancel/expire as gone" must use 3 days, not 90: 90 is the unconditional cutoff that
        // applies regardless of fill state, not the no-fill-specific one.
        //
        // Not constants. The only consumer of these numbers is the Engine
        // (Engine/TransactionHandlers/OrderLedgerConvergence.cs, VenueNotFoundRetention), which
        // lives in a different solution and cannot reference this assembly — the dependency
        // direction is brokerages implementing Engine interfaces, never the reverse. As `const`
        // they had zero callers and zero test references: a comment wearing a compiler's clothes,
        // which reads like a wired-up value and is not one. The Engine keeps its own copy of these
        // facts with its own citation; the two have to be synced by hand.

        /// <summary>
        /// Asks Binance whether it has an order under <paramref name="clientOrderId"/>, for the
        /// given brokerage-formatted symbol. Never throws — see
        /// <see cref="Interfaces.IClientOrderIdQuery.QueryByClientOrderId"/> for the contract this
        /// backs; callers (<see cref="BinanceBrokerage.QueryByClientOrderId"/>) wrap this in their
        /// own try/catch for the layers above the REST call (symbol mapping), but the REST call and
        /// response interpretation here must not add a second, uncaught way to fail.
        /// </summary>
        /// <param name="brokerageSymbol">
        /// REQUIRED on both spot and futures. Spot: docs/api/spot/rest-api.md:4245 ("symbol | STRING
        /// | YES"). Futures: docs/api/futures/usdm-rest-api.yaml, the queryOrder operation's
        /// "symbol" parameter, <c>required: true</c>. Neither endpoint has a symbol-less form.
        /// </param>
        /// <param name="clientOrderId">The <c>origClientOrderId</c> to query for.</param>
        public virtual ClientOrderIdQueryResult QueryOrderByClientOrderId(string brokerageSymbol, string clientOrderId, SecurityType? securityType = null)
        {
            if (string.IsNullOrEmpty(brokerageSymbol))
            {
                return ClientOrderIdQueryResult.QueryFailed(
                    "brokerageSymbol is required for the order query endpoint on both spot and futures");
            }

            // This method is public virtual and callable directly, not only through
            // BinanceBrokerage.QueryByClientOrderId (which already guards this at the brokerage
            // layer). Without this guard, a null/empty clientOrderId reaches
            // Uri.EscapeDataString below and throws, breaking the "Never throws" contract for any
            // direct caller.
            if (string.IsNullOrEmpty(clientOrderId))
            {
                return ClientOrderIdQueryResult.QueryFailed("clientOrderId must not be null or empty");
            }

            // Signed GET, assembled inside ExecuteSignedGetRequest so GetNonce() and HMAC signing
            // run AFTER rate-limiter acquisition (and refresh on HTTP 429 retries).
            var response = ExecuteSignedGetRequest(
                $"{ApiPrefix}/{OrderQueryEndpointFor(securityType)}",
                nonce => BuildOrderQueryString(brokerageSymbol, clientOrderId, nonce, RecvWindowMs));
            return InterpretOrderQueryResponse((int)response.StatusCode, response.Content);
        }

        /// <summary>Order-query endpoint for one product; <c>order</c> by default.</summary>
        protected virtual string OrderQueryEndpointFor(SecurityType? securityType) => "order";

        /// <summary>
        /// Builds the unsigned query string for GET <see cref="ApiPrefix"/>/order. Pulled out of
        /// <see cref="QueryOrderByClientOrderId"/> so the exact parameter names can be asserted by a
        /// unit test — nothing else in this repo exercises this request construction, so a typo'd
        /// parameter name (e.g. <c>origClientOrderId</c> misspelled) would otherwise ship with every
        /// test still green: Binance would reply -1102 "Mandatory parameter ... was not sent" to
        /// every call and every intent would permanently land QueryFailed.
        /// </summary>
        internal static string BuildOrderQueryString(
            string brokerageSymbol,
            string clientOrderId,
            long nonce,
            long recvWindow = DefaultRecvWindowMs) =>
            $"symbol={Uri.EscapeDataString(brokerageSymbol)}&origClientOrderId={Uri.EscapeDataString(clientOrderId)}&recvWindow={recvWindow.ToStringInvariant()}&timestamp={nonce.ToStringInvariant()}";

        /// <summary>
        /// The actual httpStatus/content -&gt; outcome decision. Pulled out of
        /// <see cref="QueryOrderByClientOrderId"/> so it can be unit tested against constructed
        /// responses without a live REST call — same idiom as
        /// <see cref="IsConfirmedRejection"/> for the PlaceOrder-rejection decision.
        /// </summary>
        /// <param name="httpStatus">
        /// The HTTP status code of the response. 0 means the transport layer produced no response
        /// at all (network exception swallowed into a zero status by the caller).
        /// </param>
        /// <param name="content">The raw response body.</param>
        internal static ClientOrderIdQueryResult InterpretOrderQueryResponse(int httpStatus, string content)
        {
            // HTTP 5XX and a transport failure that produced no response at all (StatusCode == 0)
            // both leave execution status unknown at the exchange — same direction as
            // IsConfirmedRejection's guard, for the same reason.
            if (httpStatus >= 500 || httpStatus == 0)
            {
                return ClientOrderIdQueryResult.QueryFailed(
                    $"Binance order query failed at the transport level (HTTP {httpStatus})");
            }

            if (httpStatus == (int)HttpStatusCode.OK)
            {
                Messages.OpenOrder order;
                try
                {
                    order = JsonConvert.DeserializeObject<Messages.OpenOrder>(content);
                }
                catch (Exception ex)
                {
                    // Deliberately catches every exception, not just JsonException. OpenOrder is
                    // deserialized through OpenOrderResponseConverter (a custom
                    // [JsonConverter]), whose CreateOrder indexes token["algoId"] on the parsed
                    // JToken. If content is well-formed JSON but not an object — an array ("[]"),
                    // a number, a string, or a bool — Json.NET happily parses it into a
                    // JValue/JArray, and indexing THAT throws ArgumentException or
                    // InvalidOperationException, not JsonException. A gateway/WAF returning HTTP
                    // 200 with a JSON array or bare value body would otherwise escape this method
                    // uncaught, contradicting the "Never throws" contract on
                    // QueryOrderByClientOrderId above. Same "we do NOT know whether the exchange
                    // actually has the order" reasoning as the malformed-body case: QueryFailed,
                    // never NotFound.
                    return ClientOrderIdQueryResult.QueryFailed(
                        $"Binance order query returned a malformed response body: {ex.Message}");
                }

                if (order == null)
                {
                    return ClientOrderIdQueryResult.QueryFailed("Binance order query returned an empty response body");
                }

                if (string.IsNullOrEmpty(order.Id))
                {
                    // HTTP 200 and a body came back, but with no usable exchange order id.
                    // Returning Found here would let a caller RecordAck an empty exchange order id
                    // into the ledger — an entry that no future fill can ever resolve to, silently.
                    return ClientOrderIdQueryResult.QueryFailed("Binance order query returned success with no usable order id");
                }

                var status = order.Status?.ToUpperInvariant();
                if (!KnownOrderStatuses.Contains(status))
                {
                    // Not fatal — IsTerminal below just defaults to false for anything
                    // unrecognized, which is the safe direction (never mistakes an unknown status
                    // for done-moving). But an unlogged unknown status means a genuinely new
                    // Binance order status shows up as "this intent never converges", with nothing
                    // pointing at why. Surface it, same as OKX's InterpretOrderQueryResponse.
                    Log.Error($"BinanceBaseRestApiClient.InterpretOrderQueryResponse(): unrecognized Binance order status '{order.Status}' for order {order.Id} — treating as non-terminal");
                }

                var isTerminal = TerminalOrderStatuses.Contains(status);
                return ClientOrderIdQueryResult.Found(order.Id, isTerminal, order.ExecutedAmount);
            }

            var (code, message) = TryParseBinanceError(content);
            if (code == NoSuchOrderCode || code == OrderArchivedCode)
            {
                return ClientOrderIdQueryResult.NotFound();
            }

            // Every other non-success response (including no parseable code at all) is
            // QueryFailed, not NotFound — the contract here is "default to QueryFailed, only the
            // one documented code is an authoritative absence", the mirror image of
            // IsConfirmedRejection's "default to confirmed, ambiguous codes must be listed".
            return ClientOrderIdQueryResult.QueryFailed(
                $"Binance order query returned an error - httpStatus: {httpStatus}, code: {code}, msg: {message}");
        }
    }
}
