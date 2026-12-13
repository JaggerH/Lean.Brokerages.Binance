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
using System.Net;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Enums;
using QuantConnect.Interfaces;
using QuantConnect.Orders.Ledger;
using QuantConnect.Securities;
using QuantConnect.Util;

namespace QuantConnect.Brokerages.Binance.Tests
{
    /// <summary>
    /// Unit tests for BinanceBrokerage.QueryByClientOrderId (IClientOrderIdQuery) - Task 8C.
    ///
    /// InterpretOrderQueryResponse is the httpStatus/content -> outcome decision extracted so it
    /// can be tested against constructed HTTP responses without a live REST call - there is no
    /// HTTP-mocking layer in this repo, so plain (status, body) pairs play the role of the "fake
    /// REST client" the task calls for. Same idiom already used for
    /// <see cref="BinanceBaseRestApiClient.IsConfirmedRejection"/> in BinanceOrderLedgerWiringTests.cs.
    ///
    /// NotFound is decided purely off Binance error code -2013 (NO_SUCH_ORDER), HTTP != 200 - source:
    /// docs/api/spot/errors.md:335-336 ("### -2013 NO_SUCH_ORDER" / "* Order does not exist.").
    /// The same file's header (docs/api/spot/errors.md:3-4, "Codes are universal, but messages can
    /// vary.") is why this is treated as authoritative for the futures endpoint too - there is no
    /// separate futures error-code mirror in this repo. Every other non-success response is
    /// QueryFailed, not NotFound.
    /// </summary>
    [TestFixture]
    public class BinanceOrderLedgerClientOrderIdQueryTests
    {
        private const string NoSuchOrderJson = @"{""code"":-2013,""msg"":""Order does not exist.""}";

        private static string OrderJson(string orderId, string clientOrderId, string status, string executedQty, string symbol = "BTCUSDT") =>
            $@"{{""symbol"":""{symbol}"",""orderId"":""{orderId}"",""clientOrderId"":""{clientOrderId}"",""status"":""{status}"",""executedQty"":""{executedQty}"",""origQty"":""1"",""price"":""0""}}";

        [Test]
        public void InterpretOrderQueryResponse_SuccessWithNewOrder_ReturnsFoundNonTerminal()
        {
            var content = OrderJson("112233", "712345678901234567", "NEW", "0");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.AreEqual("112233", result.ExchangeOrderId);
            Assert.IsFalse(result.IsTerminal);
            Assert.AreEqual(0m, result.FilledQuantity);
        }

        [Test]
        public void InterpretOrderQueryResponse_SuccessWithFilledOrder_ReturnsFoundTerminalWithFilledQuantity()
        {
            var content = OrderJson("112234", "712345678901234568", "FILLED", "0.00192834");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.AreEqual("112234", result.ExchangeOrderId);
            Assert.IsTrue(result.IsTerminal);
            Assert.AreEqual(0.00192834m, result.FilledQuantity);
        }

        [TestCase("CANCELED")]
        [TestCase("REJECTED")]
        [TestCase("EXPIRED")]
        [TestCase("EXPIRED_IN_MATCH")]
        public void InterpretOrderQueryResponse_SuccessWithTerminalStatus_ReturnsFoundTerminal(string status)
        {
            var content = OrderJson("112235", "712345678901234569", status, "0");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.IsTrue(result.IsTerminal, $"status {status} must be treated as terminal");
        }

        [Test]
        public void InterpretOrderQueryResponse_SuccessWithPartiallyFilledOrder_ReturnsFoundNonTerminal()
        {
            // Partial fills are explicitly NOT terminal - a later task writes ledger terminal
            // state off IsTerminal, and mistaking a still-live order for done would compress a
            // still-open ledger entry out from under a resting order.
            var content = OrderJson("112236", "712345678901234570", "PARTIALLY_FILLED", "0.5");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.IsFalse(result.IsTerminal, "a partially filled order is still live - must not be reported terminal");
            Assert.AreEqual(0.5m, result.FilledQuantity);
        }

        [Test]
        public void InterpretOrderQueryResponse_NoSuchOrderCode_ReturnsNotFound()
        {
            // code -2013, HTTP 400 - docs/api/spot/errors.md:335-336.
            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.BadRequest, NoSuchOrderJson);

            Assert.AreEqual(ClientOrderIdQueryOutcome.NotFound, result.Outcome);
            Assert.IsNull(result.ExchangeOrderId);
        }

        [Test]
        public void InterpretOrderQueryResponse_OrderArchivedCode_ReturnsNotFound()
        {
            // code -2026, docs/api/spot/errors.md:347-348: "Order was canceled or expired with no
            // executed qty over 90 days ago and has been archived." Folded into NotFound alongside
            // -2013: "no executed qty" makes this MORE certain than -2013's plain absence, and not
            // folding it in would leave every intent whose order aged past archival permanently
            // stuck retrying with no path to convergence.
            var content = @"{""code"":-2026,""msg"":""Order was canceled or expired with no executed qty over 90 days ago and has been archived.""}";

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.BadRequest, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.NotFound, result.Outcome);
            Assert.IsNull(result.ExchangeOrderId);
        }

        [Test]
        public void InterpretOrderQueryResponse_UnrecognizedStatus_ReturnsFoundNonTerminal()
        {
            // A status this method has never seen before must default to non-terminal (the safe
            // direction), not throw and not silently vanish - a warning is logged (not asserted
            // here, there's no logging capture in this test project; see OKX's equivalent test for
            // the same limitation) but the outcome itself must still be usable.
            var content = OrderJson("112299", "712345678901234599", "SOME_NEW_STATUS", "0");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.Found, result.Outcome);
            Assert.IsFalse(result.IsTerminal, "an unrecognized status must default to non-terminal, not terminal");
        }

        [TestCase(HttpStatusCode.InternalServerError)]
        [TestCase(HttpStatusCode.BadGateway)]
        [TestCase(HttpStatusCode.ServiceUnavailable)]
        public void InterpretOrderQueryResponse_Http5xx_ReturnsQueryFailed(HttpStatusCode status)
        {
            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)status, "");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [Test]
        public void InterpretOrderQueryResponse_TransportFailure_HttpStatusZero_ReturnsQueryFailed()
        {
            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse(0, "");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [Test]
        public void InterpretOrderQueryResponse_MalformedBody_ReturnsQueryFailed()
        {
            // HTTP 200 but the body is not JSON at all - we do NOT know whether the exchange
            // actually has the order, so this must not become NotFound.
            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, "not json");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [TestCase("[]")]
        [TestCase("123")]
        [TestCase(@"""oops""")]
        [TestCase("true")]
        public void InterpretOrderQueryResponse_ValidJsonButNotAnObject_ReturnsQueryFailedNotThrows(string content)
        {
            // OpenOrder's [JsonConverter] (OpenOrderResponseConverter -> OrderResponseConverterBase)
            // indexes token["algoId"] on the parsed JToken. When content is well-formed JSON but not
            // an object - array, number, string, bool - that index throws ArgumentException or
            // InvalidOperationException, NOT JsonException. A narrower catch would let an HTTP 200
            // with one of these bodies (e.g. from a gateway/WAF) escape uncaught, contradicting the
            // "Never throws" contract on QueryOrderByClientOrderId.
            ClientOrderIdQueryResult result = null;
            Assert.DoesNotThrow(() => result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content));

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [Test]
        public void InterpretOrderQueryResponse_EmptyBody_ReturnsQueryFailed()
        {
            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, "");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
        }

        [Test]
        public void InterpretOrderQueryResponse_SuccessWithEmptyOrderId_ReturnsQueryFailed()
        {
            // HTTP 200 and a body came back, but orderId is an empty string. Returning Found here
            // would let a caller RecordAck an empty exchange order id into the ledger - an entry
            // no future fill can ever resolve to, with nothing that goes red (this is the exact
            // failure mode OKX's Task 8B guarded against).
            var content = OrderJson("", "712345678901234571", "NEW", "0");

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.OK, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNull(result.ExchangeOrderId);
        }

        [Test]
        public void InterpretOrderQueryResponse_OtherErrorCode_ReturnsQueryFailed()
        {
            // Any other non-success code is ambiguous or otherwise non-committal - not the one
            // code that means "confirmed absent". E.g. -1121 Invalid symbol.
            var content = @"{""code"":-1121,""msg"":""Invalid symbol.""}";

            var result = BinanceBaseRestApiClient.InterpretOrderQueryResponse((int)HttpStatusCode.BadRequest, content);

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsTrue(result.FailureReason.Contains("-1121"));
        }

        // ------------------------------------------------------------------
        // BuildOrderQueryString - the request construction itself. Nothing above this line ever
        // calls QueryOrderByClientOrderId, so without these, every parameter name in the request
        // could be wrong (e.g. origClientOrderId misspelled) and all tests would still be green:
        // Binance would reply -1102 to every call and every intent would permanently QueryFailed.
        // ------------------------------------------------------------------

        /// <summary>
        /// Asserted as a whole literal, not parameter-by-parameter Contains: per-parameter checks
        /// catch a misspelled name but not an EXTRA parameter, a reordering, or a stray separator —
        /// and the string is signed, so anything the signature covers has to be exact. The OKX side
        /// asserts the same way.
        /// </summary>
        [Test]
        public void BuildOrderQueryString_IsExactlyTheDocumentedRequest()
        {
            var query = BinanceBaseRestApiClient.BuildOrderQueryString("BTCUSDT", "712345678901234567", 1_700_000_000_000L);

            Assert.AreEqual("symbol=BTCUSDT&origClientOrderId=712345678901234567&recvWindow=10000&timestamp=1700000000000", query);
        }

        [Test]
        public void BuildOrderQueryString_EscapesClientOrderId()
        {
            // Not a realistic Binance clientOrderId (those are constrained to a safe charset), but
            // proves the value goes through Uri.EscapeDataString rather than being interpolated raw.
            var query = BinanceBaseRestApiClient.BuildOrderQueryString("BTCUSDT", "a b&c", 1L);

            Assert.AreEqual("symbol=BTCUSDT&origClientOrderId=a%20b%26c&recvWindow=10000&timestamp=1", query);
        }

        private static readonly RateGate NoOpRateGate = new RateGate(1000, TimeSpan.FromSeconds(1));

        [Test]
        public void QueryOrderByClientOrderId_EmptyBrokerageSymbol_ReturnsQueryFailedWithoutCallingOut()
        {
            // Guard lives in QueryOrderByClientOrderId itself, not just the brokerage layer above
            // it - this is public virtual and callable directly. Constructing the client does no
            // I/O (RestClient only stores the base URL), so this stays a pure unit test.
            var apiClient = new BinanceGlobalSpotRestApiClient(null, null, "key", "secret", "https://api.binance.com", NoOpRateGate);

            var result = apiClient.QueryOrderByClientOrderId("", "712345678901234567");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [TestCase(null)]
        [TestCase("")]
        public void QueryOrderByClientOrderId_NullOrEmptyClientOrderId_ReturnsQueryFailedWithoutCallingOut(string clientOrderId)
        {
            // The null/empty guard on BinanceBrokerage.QueryByClientOrderId does not protect a
            // caller that reaches this public virtual method directly - without a guard here too,
            // Uri.EscapeDataString(null) inside BuildOrderQueryString throws.
            var apiClient = new BinanceGlobalSpotRestApiClient(null, null, "key", "secret", "https://api.binance.com", NoOpRateGate);

            ClientOrderIdQueryResult result = null;
            Assert.DoesNotThrow(() => result = apiClient.QueryOrderByClientOrderId("BTCUSDT", clientOrderId));

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        // ------------------------------------------------------------------
        // QueryByClientOrderId - the public IClientOrderIdQuery entry point.
        // ------------------------------------------------------------------

        [Test]
        public void QueryByClientOrderId_UnderlyingCallThrows_ReturnsQueryFailedInsteadOfThrowing()
        {
            // A bare, never-Connect()-ed brokerage: _symbolMapper is null and ApiClient resolves to
            // null (the lazy field itself is never set), so reaching either one throws a
            // NullReferenceException. Proves the "must not throw" contract end-to-end for every
            // layer QueryByClientOrderId wraps - symbol mapping and the REST call alike.
            var brokerage = new BinanceBrokerage();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);

            ClientOrderIdQueryResult result = null;
            Assert.DoesNotThrow(() => result = ((IClientOrderIdQuery)brokerage).QueryByClientOrderId(symbol, "712345678901234567"));

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }

        [Test]
        public void QueryByClientOrderId_CrossMargin_RefusesToAnswerNotFound()
        {
            // The margin interface (/sapi/v1/margin/order) has no local doc mirror, so none of the
            // NotFound rules are verified there - and NotFound is the one answer the ledger writes
            // as an irreversible Dead. On that interface the query must degrade to QueryFailed
            // before it ever reaches the REST client.
            var brokerage = new BinanceBrokerage();
            var field = typeof(BinanceBrokerage).GetField("_connectionMode",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            Assert.IsNotNull(field, "_connectionMode moved - the cross-margin guard reads it");
            field.SetValue(brokerage, BinanceConnectionMode.CrossMarginToken);
            var symbol = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);

            var result = ((IClientOrderIdQuery)brokerage).QueryByClientOrderId(symbol, "712345678901234567");

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsTrue(result.FailureReason.Contains("margin"), result.FailureReason);
        }

        [TestCase(null)]
        [TestCase("")]
        public void QueryByClientOrderId_NullOrEmptyClientOrderId_ReturnsQueryFailedWithoutCallingOut(string clientOrderId)
        {
            var brokerage = new BinanceBrokerage();
            var symbol = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);

            var result = ((IClientOrderIdQuery)brokerage).QueryByClientOrderId(symbol, clientOrderId);

            Assert.AreEqual(ClientOrderIdQueryOutcome.QueryFailed, result.Outcome);
            Assert.IsNotNull(result.FailureReason);
        }
    }
}
