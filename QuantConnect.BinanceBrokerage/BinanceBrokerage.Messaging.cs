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

using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Data.Market;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Orders.Fees;
using QuantConnect.Orders.Ledger;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using Newtonsoft.Json.Linq;
using QuantConnect.Data;
using System.Linq;
using QuantConnect.Brokerages.Binance.Extensions;
using QuantConnect.Brokerages.Binance.Enums;
using QuantConnect.Util;

namespace QuantConnect.Brokerages.Binance
{
    public partial class BinanceBrokerage
    {
        private IDataAggregator _aggregator;

        /// <summary>
        /// Locking object for the Ticks list in the data queue handler
        /// </summary>
        protected readonly object TickLocker = new object();

        /// <summary>
        /// Entry point for everything the private user data stream says. Internal rather than
        /// private so the market-data-only guard below can be tested at the boundary it defends.
        /// </summary>
        internal void OnUserMessage(WebSocketMessage webSocketMessage)
        {
            var e = (WebSocketClientWrapper.TextMessage)webSocketMessage.Data;

            try
            {
                if (Log.DebuggingEnabled)
                {
                    Log.Debug($"BinanceBrokerage.OnUserMessage(): {e.Message}");
                }

                var obj = JObject.Parse(e.Message);
                _lastUserMessageUtc = DateTime.UtcNow;

                var objError = obj["error"];
                if (objError != null)
                {
                    var error = objError.ToObject<ErrorMessage>();
                    if (!IsDataQueueHandlerOnly)
                    {
                        InvalidatePrivateOrderStream($"user data stream error ({error?.Code}): {error?.Message}");
                    }
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, error.Code, error.Message));
                    return;
                }

                if (TryHandleUserStreamSubscribeResponse(obj))
                {
                    return;
                }

                // The venue is about to close this socket; a reconnect on the same key would be
                // refused. Only a fresh key (Connect() creates one) brings the private stream back.
                if (obj["e"]?.Value<string>() == "listenKeyExpired")
                {
                    InvalidatePrivateOrderStream("listenKey expired", clearListenKey: true);
                    OnListenKeyExpired();
                    return;
                }

                if (obj["e"]?.Value<string>() == "eventStreamTerminated" ||
                    obj["event"]?["e"]?.Value<string>() == "eventStreamTerminated")
                {
                    InvalidatePrivateOrderStream("user data event stream terminated");
                    Log.Error($"BinanceBrokerage.OnUserMessage(): {MarketName} received eventStreamTerminated; private order stream marked NotReady.");
                    return;
                }

                // 行情专用实例不处理私有订单回报。它没有算法、没有账本、没有自己的单，唯一能做的
                // 事就是对交易实例的单发假警报——OnFillOrder 会对每一张单发出 UnknownOwnClientOrderId
                // （停机级）告警，真正的停机信号就淹死在里面了。判据是构造形态（是否被注入算法），
                // 不是 Ledger 是否为空：会交易但账本没接上的实例必须继续吵。见 IsDataQueueHandlerOnly。
                // 今天这条分支走不到（Initialize 只在有算法时才连用户数据流），把它写成显式契约而不是
                // 依赖"流恰好没连上"这个巧合——data-queue-handler 这份列表里的实例是有凭据的。
                if (IsDataQueueHandlerOnly)
                {
                    return;
                }

                // Event-driven, so the adjudicator treats it as informational (no silence threshold).
                BrokerageDataService.Instance.RecordChannelHeartbeat(MarketName, "user-data");

                var objData = obj;
                if (TryGetExecution(objData, out var execution, out var action))
                {
                    if (!ShouldHandleExecution(execution))
                    {
                        return;
                    }

                    switch (action)
                    {
                        case ExecutionAction.Cancel:
                        case ExecutionAction.Fill:
                            OnFillOrder(execution);
                            break;
                        case ExecutionAction.NewOrder:
                            OnNewBrokerageOrder(execution);
                            break;
                            // ExecutionAction.None: routine update — nothing to do
                    }
                }
            }
            catch (Exception exception)
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, -1, $"Parsing wss message failed. Data: {e.Message} Exception: {exception}"));
                throw;
            }
        }

        /// <summary>
        /// Handles Binance WS-API v3 acknowledgments for <c>userDataStream.subscribe.signature</c>
        /// and <c>userDataStream.subscribe.listenToken</c>. Only an exact request <c>id</c> match
        /// with <c>status == 200</c> promotes the private stream to <see cref="PrivateOrderStreamReadiness.Ready"/>.
        /// </summary>
        private bool TryHandleUserStreamSubscribeResponse(JObject obj)
        {
            var id = obj["id"]?.Value<string>();
            var statusToken = obj["status"];
            if (string.IsNullOrEmpty(id) || statusToken == null || statusToken.Type != JTokenType.Integer)
            {
                return false;
            }

            string pendingId;
            lock (_orderStreamStatusLock)
            {
                pendingId = _pendingUserStreamSubscribeId;
            }

            if (string.IsNullOrEmpty(pendingId) || !string.Equals(id, pendingId, StringComparison.Ordinal))
            {
                return false;
            }

            var status = statusToken.Value<int>();
            var methodLabel = _connectionMode == BinanceConnectionMode.CrossMarginToken
                ? "userDataStream.subscribe.listenToken"
                : "userDataStream.subscribe.signature";

            if (status == 200)
            {
                var subscriptionId = obj["result"]?["subscriptionId"]?.ToString();
                var reason = string.IsNullOrEmpty(subscriptionId)
                    ? $"{methodLabel} confirmed (status=200)"
                    : $"{methodLabel} confirmed (status=200, subscriptionId={subscriptionId})";

                if (!IsDataQueueHandlerOnly && !_disposed && WebSocket?.IsOpen == true)
                {
                    MarkPrivateOrderStreamReady(reason, expectedPendingId: id);
                }
                else
                {
                    InvalidatePrivateOrderStream($"{methodLabel} ACK arrived while socket was not open");
                }
            }
            else
            {
                InvalidatePrivateOrderStream($"{methodLabel} rejected (status={status})");
            }

            return true;
        }

        /// <summary>
        /// The user stream said <c>listenKeyExpired</c>: the keep-alive must have failed (or the key
        /// was closed elsewhere), so the socket is torn down and reopened on a new key — the same
        /// pair the daily restart uses. Off the receive thread, because <c>Disconnect()</c> closes the
        /// socket that is delivering this very message. Virtual so a test can observe the decision
        /// without a live socket.
        /// </summary>
        protected virtual void OnListenKeyExpired()
        {
            Log.Error($"BinanceBrokerage.OnUserMessage(): {MarketName} user data stream reported listenKeyExpired - " +
                      "the keep-alive did not hold the key; reconnecting on a fresh listen key.");
            System.Threading.Tasks.Task.Run(() =>
            {
                try
                {
                    Disconnect();
                    Connect();
                }
                catch (Exception exception)
                {
                    Log.Error($"BinanceBrokerage.OnListenKeyExpired(): {MarketName} reconnect failed: {exception.Message}");
                }
            });
        }

        /// <summary>
        /// Tries to parse a WebSocket JSON payload into an <see cref="Execution"/> and determines
        /// what action the brokerage should take for it.
        /// </summary>
        /// <remarks>
        /// Handles three wire formats:
        /// <list type="number">
        ///   <item><c>{ "e": "executionReport", … }</c> — standard Spot stream</item>
        ///   <item><c>{ "e": "ORDER_TRADE_UPDATE", "o": { … } }</c> — Futures stream</item>
        ///   <item><c>{ "subscriptionId": …, "event": { "e": "executionReport", … } }</c> — Spot WS-API</item>
        /// </list>
        /// </remarks>
        internal static bool TryGetExecution(JObject objData, out Execution execution, out ExecutionAction action)
        {
            action = ExecutionAction.None;
            execution = null;
            var objEventType = objData["e"];
            if (objEventType != null)
            {
                var eventType = objEventType.ToObject<string>();
                switch (eventType)
                {
                    case "executionReport":
                        execution = objData.ToObject<Execution>();
                        execution.SecurityType = SecurityType.Crypto;
                        break;
                    case "ORDER_TRADE_UPDATE":
                        execution = objData["o"].ToObject<Execution>();
                        execution.SecurityType = SecurityType.CryptoFuture;
                        execution.FuturesType = objData["fs"]?.Value<string>();
                        break;
                    default:
                        return false;
                }
            }
            else if (objData["event"]?["e"]?.Value<string>() == "executionReport")
            {
                execution = objData["event"].ToObject<Execution>();
                execution.SecurityType = SecurityType.Crypto;
            }

            if (execution == null)
            {
                return false;
            }

            switch (execution.ExecutionType?.ToUpperInvariant())
            {
                case "TRADE":
                    action = ExecutionAction.Fill;
                    break;
                // x:EXPIRED, o:STOP / STOP_MARKET, er:0 — the stop price was hit and the trigger
                // order is consumed normally; the child limit/market order arrives in a separate
                // NEW event. Skip this event to avoid marking the Lean order as 'Invalid'.
                // When er is non-zero (e.g. 8 = FOK rejected after trigger) the stop order
                // genuinely failed and must be reported — fall through to the general EXPIRED case.
                case "EXPIRED"
                when (execution.OrderType.Equals("STOP", StringComparison.OrdinalIgnoreCase)
                    || execution.OrderType.Equals("STOP_MARKET", StringComparison.OrdinalIgnoreCase))
                    && execution.ExpiredReason == FuturesExpiredReason.None:
                    action = ExecutionAction.None;
                    break;
                case "EXPIRED":
                    action = ExecutionAction.Fill;
                    break;
                // Self-trade prevention. docs/api/spot/enums.md:197 —「The order has expired due to
                // STP」, paired with order status EXPIRED_IN_MATCH (enums.md:57). It is terminal:
                // the order is off the book. Leaving it in ExecutionAction.None means OnFillOrder
                // never runs, so Lean keeps believing the order is alive AND the ledger entry stays
                // Acked forever (Compact can never clear it, every restart re-queries it).
                // Same-account self-matching is the normal condition in a two-sided arbitrage
                // strategy and Binance spot defaults most pairs to EXPIRE_MAKER, so this is not a
                // corner case. Routing through Fill is right even though nothing filled:
                // docs/api/spot/CHANGELOG.md:1505 says l/L/Y are always 0 on this event (the
                // prevented amounts go to pl/pL/pY), and any earlier partial fills already arrived
                // in their own TRADE events, so the resulting OrderEvent carries quantity 0.
                case "TRADE_PREVENTION":
                    action = ExecutionAction.Fill;
                    break;
                case "NEW":
                    action = ExecutionAction.NewOrder;
                    break;
                case "CANCELED":
                    action = ExecutionAction.Cancel;
                    break;
                // REJECTED (and anything else unrecognized) falls into ExecutionAction.None:
                // neither OnFillOrder nor OnNewBrokerageOrder ever sees it, so no inbound path
                // writes RecordClosed for a rejection. That is fine only because PlaceOrder's own
                // synchronous confirmed-rejection path (RecordClosedOrAlarm, gated by
                // IsConfirmedRejection) already closes the ledger entry before this WS message
                // even arrives. If a case is ever added here to route REJECTED through Fill/Cancel,
                // this becomes a second, currently-absent writer for the same terminal state.
                default:
                    action = ExecutionAction.None;
                    break;
            }

            return true;
        }

        /// <summary>
        /// Whether a parsed order report belongs to a product this instance trades. True for every
        /// single-product brokerage; a multi-product one (Portfolio Margin) refuses the products it
        /// does not carry, out loud, instead of mapping their symbols onto the wrong product.
        /// </summary>
        protected virtual bool ShouldHandleExecution(Execution execution) => true;

        internal void OnDataMessage(WebSocketMessage webSocketMessage, SecurityType securityType)
        {
            var e = (WebSocketClientWrapper.TextMessage)webSocketMessage.Data;

            try
            {
                var obj = JObject.Parse(e.Message);

                var objError = obj["error"];
                if (objError != null)
                {
                    var error = objError.ToObject<ErrorMessage>();
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, error.Code, error.Message));
                    return;
                }

                string streamName = null;
                var objData = obj;
                if (obj["stream"] != null && obj["data"] is JObject wrappedData)
                {
                    streamName = obj["stream"].Value<string>();
                    objData = wrappedData;
                }

                var objEventType = objData["e"];
                if (objEventType != null)
                {
                    var eventType = objEventType.ToObject<string>();

                    switch (eventType)
                    {
                        case "trade":
                        case "aggTrade":
                            HandleTradeTick(objData, securityType);
                            break;
                        case "bookTicker":
                            // futures stream the event type but spot doesn't, that's why we have the 'else if' below
                            HandleQuoteTick(objData, securityType);
                            break;
                        case "depthUpdate":
                            HandleOrderbookUpdate(objData, streamName, securityType, isFuturesDepthUpdate: true);
                            break;
                        case "markPriceUpdate":
                            HandleMarkPriceUpdate(objData, securityType);
                            break;
                    }
                }
                else if (objData["bids"] != null && objData["asks"] != null)
                {
                    HandleOrderbookUpdate(objData, streamName, securityType, isFuturesDepthUpdate: false);
                }
                else if (objData["u"] != null)
                {
                    HandleQuoteTick(objData, securityType);
                }
            }
            catch (Exception exception)
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, -1, $"Parsing wss message failed. Data: {e.Message} Exception: {exception}"));
                throw;
            }
        }

        private void HandleTradeTick(JObject objData, SecurityType securityType)
        {
            var trade = objData.ToObject<Trade>();
            if (trade == null || string.IsNullOrWhiteSpace(trade.Symbol))
            {
                return;
            }

            var symbol = TryGetLeanSymbol(trade.Symbol, securityType);
            if (symbol == null)
            {
                return;
            }

            // Trade feeds include both lower-case "t" (trade id) and upper-case "T" (trade time),
            // which confuses case-insensitive JSON deserialization into Trade.Time.
            var tradeTimeMs = TryReadLong(objData["T"]) ?? TryReadLong(objData["E"]);
            var time = tradeTimeMs.HasValue && tradeTimeMs.Value > 0
                ? Time.UnixMillisecondTimeStampToDateTime(tradeTimeMs.Value)
                : DateTime.UtcNow;

            var tradeId = TryReadLong(objData["t"]) ?? TryReadLong(objData["a"]) ?? 0;

            BrokerageDataService.Instance.RecordMarketDataMessage(symbol, movedTheBook: false, sequenceId: tradeId);
            EmitTradeTick(symbol, time, trade.Price, trade.Quantity);
        }

        private void HandleQuoteTick(JObject objData, SecurityType securityType)
        {
            var quote = objData.ToObject<BestBidAskQuote>();
            if (quote == null || string.IsNullOrWhiteSpace(quote.Symbol))
            {
                return;
            }

            var symbol = TryGetLeanSymbol(quote.Symbol, securityType);
            if (symbol == null)
            {
                return;
            }

            BrokerageDataService.Instance.RecordMarketDataMessage(symbol, movedTheBook: true, sequenceId: quote.OrderBookUpdateId);
            EmitQuoteTick(
                symbol,
                quote.BestBidPrice,
                quote.BestBidSize,
                quote.BestAskPrice,
                quote.BestAskSize);
        }

        private void HandleOrderbookUpdate(JObject objData, string streamName, SecurityType securityType, bool isFuturesDepthUpdate)
        {
            var brokerageSymbol = objData["s"]?.Value<string>();
            if (string.IsNullOrWhiteSpace(brokerageSymbol) && !string.IsNullOrWhiteSpace(streamName))
            {
                var atIndex = streamName.IndexOf('@');
                if (atIndex > 0)
                {
                    brokerageSymbol = streamName.Substring(0, atIndex).ToUpperInvariant();
                }
            }

            var symbol = TryGetLeanSymbol(brokerageSymbol, securityType);
            if (symbol == null)
            {
                return;
            }

            var bidsArray = (isFuturesDepthUpdate ? objData["b"] : objData["bids"]) as JArray;
            var asksArray = (isFuturesDepthUpdate ? objData["a"] : objData["asks"]) as JArray;

            var bids = ParseOrderbookLevels(bidsArray, descending: true);
            var asks = ParseOrderbookLevels(asksArray, descending: false);

            var updateId = (isFuturesDepthUpdate ? TryReadLong(objData["u"]) : TryReadLong(objData["lastUpdateId"])) ?? 0;
            var timestampMs = TryReadLong(objData["T"]) ?? TryReadLong(objData["E"]);
            var time = timestampMs.HasValue && timestampMs.Value > 0
                ? Time.UnixMillisecondTimeStampToDateTime(timestampMs.Value)
                : DateTime.UtcNow;

            var orderbook = new Orderbook(symbol, time)
            {
                Bids = bids,
                Asks = asks,
                Levels = Math.Max(bids.Count, asks.Count)
            };
            if (bids.Count > 0)
            {
                orderbook.BidPrice = bids[0].Price;
                orderbook.BidSize = bids[0].Size;
            }
            if (asks.Count > 0)
            {
                orderbook.AskPrice = asks[0].Price;
                orderbook.AskSize = asks[0].Size;
            }
            orderbook.Value = orderbook.GetMidPrice();

            BrokerageDataService.Instance.RecordMarketDataMessage(symbol, movedTheBook: true, sequenceId: updateId);

            if (_aggregator == null)
            {
                return;
            }

            lock (TickLocker)
            {
                _aggregator.Update(orderbook);
                if (bids.Count > 0 && asks.Count > 0)
                {
                    var quoteTick = new Tick
                    {
                        Symbol = symbol,
                        Time = time,
                        TickType = TickType.Quote,
                        BidPrice = bids[0].Price,
                        BidSize = bids[0].Size,
                        AskPrice = asks[0].Price,
                        AskSize = asks[0].Size
                    };
                    quoteTick.SetValue();
                    _aggregator.Update(quoteTick);
                }
            }
        }

        private static List<OrderbookLevel> ParseOrderbookLevels(JArray levelsArray, bool descending)
        {
            var levels = new List<OrderbookLevel>();
            if (levelsArray == null)
            {
                return levels;
            }

            foreach (var entry in levelsArray)
            {
                if (entry is not JArray pair || pair.Count < 2)
                {
                    continue;
                }

                if (!TryReadDecimal(pair[0], out var price) || !TryReadDecimal(pair[1], out var size))
                {
                    continue;
                }

                if (price > 0m && size > 0m)
                {
                    levels.Add(new OrderbookLevel(price, size));
                }
            }

            levels.Sort(descending
                ? static (a, b) => b.Price.CompareTo(a.Price)
                : static (a, b) => a.Price.CompareTo(b.Price));

            return levels;
        }

        private static bool TryReadDecimal(JToken token, out decimal value)
        {
            value = 0m;
            if (token == null || token.Type == JTokenType.Null)
            {
                return false;
            }

            if (token.Type == JTokenType.Float || token.Type == JTokenType.Integer)
            {
                try
                {
                    value = token.Value<decimal>();
                    return true;
                }
                catch
                {
                    return false;
                }
            }

            return decimal.TryParse(token.ToString(), NumberStyles.Float, CultureInfo.InvariantCulture, out value);
        }

        private const long MaxValidUnixTimestampMs = 253402300799999L;

        private void HandleMarkPriceUpdate(JObject objData, SecurityType securityType)
        {
            if (securityType != SecurityType.CryptoFuture || objData == null)
            {
                return;
            }

            var symbolToken = objData["s"];
            var brokerageSymbol = symbolToken?.Type == JTokenType.String ? symbolToken.Value<string>() : null;
            if (string.IsNullOrWhiteSpace(brokerageSymbol))
            {
                return;
            }

            if (!TryReadDecimal(objData["r"], out var fundingRate))
            {
                return;
            }

            if (!TryReadUnixMsUtc(objData["T"], out var nextFundingTime))
            {
                return;
            }

            var eventTime = TryReadUnixMsUtc(objData["E"], out var parsedEventTime)
                ? parsedEventTime
                : DateTime.UtcNow;

            var symbol = TryGetLeanSymbol(brokerageSymbol, securityType);
            if (symbol == null || symbol.SecurityType != SecurityType.CryptoFuture)
            {
                return;
            }

            var premiumIndex = 0m;
            if (TryReadDecimal(objData["p"], out var markPrice) &&
                TryReadDecimal(objData["i"], out var indexPrice) &&
                markPrice > 0m &&
                indexPrice > 0m)
            {
                try
                {
                    premiumIndex = (markPrice - indexPrice) / indexPrice;
                }
                catch (OverflowException)
                {
                    premiumIndex = 0m;
                }
            }

            BrokerageDataService.Instance.EmitFundingRateUpdated(symbol, new BrokerageDataService.FundingRate
            {
                CurrentRate = fundingRate,
                SettlementTime = nextFundingTime,
                NextSettlementTime = nextFundingTime,
                PremiumIndex = premiumIndex,
                UpdatedAt = eventTime
            });
        }

        private static bool TryReadUnixMsUtc(JToken token, out DateTime utcTime)
        {
            utcTime = default;
            var ms = TryReadLong(token);
            if (!ms.HasValue || ms.Value <= 0 || ms.Value > MaxValidUnixTimestampMs)
            {
                return false;
            }

            utcTime = Time.UnixMillisecondTimeStampToDateTime(ms.Value);
            return true;
        }

        private static long? TryReadLong(JToken token)
        {
            if (token == null || token.Type == JTokenType.Null)
            {
                return null;
            }

            if (token.Type == JTokenType.Integer)
            {
                try
                {
                    return token.Value<long>();
                }
                catch
                {
                    return null;
                }
            }

            return long.TryParse(token.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : null;
        }

        private void EmitQuoteTick(Symbol symbol, decimal bidPrice, decimal bidSize, decimal askPrice, decimal askSize)
        {
            if (_aggregator == null)
            {
                return;
            }

            var tick = new Tick
            {
                AskPrice = askPrice,
                BidPrice = bidPrice,
                Time = DateTime.UtcNow,
                Symbol = symbol,
                TickType = TickType.Quote,
                AskSize = askSize,
                BidSize = bidSize
            };
            tick.SetValue();

            lock (TickLocker)
            {
                _aggregator.Update(tick);
            }
        }

        private void EmitTradeTick(Symbol symbol, DateTime time, decimal price, decimal quantity)
        {
            if (_aggregator == null)
            {
                return;
            }

            var tick = new Tick
            {
                Symbol = symbol,
                Value = price,
                Quantity = Math.Abs(quantity),
                Time = time,
                TickType = TickType.Trade
            };

            lock (TickLocker)
            {
                _aggregator.Update(tick);
            }
        }

        internal void OnFillOrder(Execution data)
        {
            try
            {
                var leanSymbol = TryGetLeanSymbol(data.Symbol, data.SecurityType);
                // AlgoOrderId has no matching client key here (Futures algo orders use a separate
                // clientAlgoId, out of scope — see BinanceBrokerage.BuildClientOrderId), so it is
                // never ledger-resolvable; data.ClientOrderId pairs only with data.OrderId.
                var order = GetLeanOrder(data.AlgoOrderId, null, leanSymbol, out var entry);
                if (order == null)
                {
                    order = GetLeanOrder(data.OrderId, data.ClientOrderId, leanSymbol, out entry);
                }

                // 闭账凭回报，归属凭 RunId，两者解耦（spec:
                // Lean docs/superpowers/specs/2026-08-26-ledger-close-on-late-terminal-report.md）。
                // 账本命中（entry != null）就补记，不以解析出本地订单为前提——RunId 守卫拦下的
                // 迟到回报、Rebind 映射失效的回报，都照样按 clOrdId 写：
                // - RecordAck：回报证明这单到了交易所（携带 data.OrderId）。条目还停在 Intent
                //   说明 PlaceOrder 的 REST ack 因超时/网络错丢了，不补记则每次启动都触发洗不掉
                //   的告警。已 Acked 的条目不重复调用（RecordAckOrAlarm 内部用 entry 判断）。
                // - RecordClosed：回报宣告终态就是"已在场所终结"的证据，不写则 Compact 永远
                //   无货可清、条目永久卡在 Acked。必须在下面的"重复撤单"早退之前写：REST
                //   CancelOrder 成功会同步置 Canceled 并发事件，随后的 WS CANCELED 回声会命中
                //   早退。重复回报由 entry.State 去重，不产生第二条 Amend。
                // 归属不可信只影响下面的成交上报（return），不影响这两笔。
                var ledger = Ledger;
                var status = ConvertOrderStatus(data.OrderStatus, out var message);
                if (entry != null)
                {
                    RecordAckOrAlarm(ledger, entry.ClientOrderId, data.OrderId, entry.LeanOrderId, nameof(OnFillOrder), entry);
                    if (status.IsClosed())
                    {
                        RecordClosedOrAlarm(ledger, entry.ClientOrderId, entry.LeanOrderId, nameof(OnFillOrder), entry);
                    }
                }

                if (order == null)
                {
                    ReportUnresolvedReport(data.ClientOrderId, data.OrderId, data.AlgoOrderId, entry, nameof(OnFillOrder));

                    // A TRADE whose NEW never reached us — an ADL, or a reconnect in the middle of
                    // a liquidation. OnNewBrokerageOrder covers the ordinary case; without this
                    // fallback the remainder are dropped and the engine account silently falls
                    // behind the venue from this fill on.
                    // spec: Lean docs/superpowers/specs/2026-08-26-unowned-fill-handling.md
                    order = TryAdoptExternalOrder(data);
                    if (order == null)
                    {
                        return;
                    }
                    entry = null; // an adopted order has no ledger entry of ours to back-fill
                }

                // CancelOrder (REST) fires OnOrderEvent(Canceled) immediately on success.
                // The subsequent WS CANCELED event is a duplicate — skip it to avoid
                // sending the same terminal status twice. External cancels arrive here
                // with the order in a non-canceled state, so they still propagate correctly.
                if (order.Status == status && status == OrderStatus.Canceled)
                {
                    return;
                }

                var fillPrice = data.LastExecutedPrice;
                var fillQuantity = data.Direction == OrderDirection.Sell ? -data.LastExecutedQuantity : data.LastExecutedQuantity;
                var updTime = Time.UnixMillisecondTimeStampToDateTime(data.TransactionTime);
                var orderFee = OrderFee.Zero;
                if (!string.IsNullOrEmpty(data.FeeCurrency))
                {
                    // might not be sent if zero fee
                    orderFee = new OrderFee(new CashAmount(data.Fee, data.FeeCurrency));
                }
                message ??= $"Binance Order Event {data.Direction}";
                var orderEvent = new OrderEvent
                (
                    order.Id, order.Symbol, updTime, status,
                    data.Direction, fillPrice, fillQuantity,
                    orderFee, message
                )
                {
                    // 这一行是"成交不被重复补记"的全部依据。对账（ReconcilableBrokerageTransactionHandler）
                    // 每分钟拉一次成交历史，用 ExecutionId 字符串相等去比对本地已有事件；WS 这边不设，
                    // 两边就永远匹配不上，每一笔 WS 已记的成交都会被当成"漏掉的"再补记一次，仓位翻倍
                    // 且全程无报错。格式必须与 AccountTrade.ExecutionId 逐字一致——所以两边都只调
                    // QualifyExecutionId，不许任何一侧自己拼。symbol 用币安原始符号（data.Symbol），
                    // 不是 LEAN 的 Symbol：成交历史那端只知道原始符号。
                    ExecutionId = BinanceFillExtensions.QualifyExecutionId(data.Symbol, data.TradeId)
                };

                AdjustSpotFreeCashForFill(orderEvent);
                OnOrderEvent(orderEvent);
            }
            catch (Exception e)
            {
                Log.Error(e);
                throw;
            }
        }

        private void AdjustSpotFreeCashForFill(OrderEvent orderEvent)
        {
            if (!PublishesSpotFreeCash || orderEvent == null || string.IsNullOrWhiteSpace(MarketName))
            {
                return;
            }

            if ((orderEvent.Status != OrderStatus.Filled && orderEvent.Status != OrderStatus.PartiallyFilled) ||
                orderEvent.FillQuantity == 0m ||
                orderEvent.FillPrice <= 0m ||
                orderEvent.Symbol == null ||
                orderEvent.Symbol.SecurityType != SecurityType.Crypto)
            {
                return;
            }

            var quoteCurrency = TryResolveQuoteCurrency(orderEvent.Symbol);
            if (string.IsNullOrWhiteSpace(quoteCurrency))
            {
                return;
            }

            var notional = Math.Abs(orderEvent.FillQuantity) * orderEvent.FillPrice;
            var delta = orderEvent.FillQuantity > 0m
                ? -(notional * 1.002m)
                : notional * 0.998m;

            BrokerageDataService.Instance.AdjustSpotFreeCash(MarketName, quoteCurrency, delta);
        }

        private string TryResolveQuoteCurrency(Symbol symbol)
        {
            if (symbol == null)
            {
                return null;
            }

            try
            {
                if (_algorithm?.Securities != null &&
                    _algorithm.Securities.TryGetValue(symbol, out var security) &&
                    !string.IsNullOrWhiteSpace(security?.QuoteCurrency?.Symbol))
                {
                    return security.QuoteCurrency.Symbol;
                }

                if (CurrencyPairUtil.TryDecomposeCurrencyPair(symbol, out _, out var quoteCurrency) &&
                    !string.IsNullOrWhiteSpace(quoteCurrency))
                {
                    return quoteCurrency;
                }
            }
            catch
            {
                // Defensive: missing symbol metadata must never break fill reporting.
            }

            return null;
        }

        internal void OnNewBrokerageOrder(Execution execution)
        {
            // If Lean already tracks this order (placed via PlaceOrder), skip it
            var leanSymbol = TryGetLeanSymbol(execution.Symbol, execution.SecurityType);
            var existingOrder = GetLeanOrder(execution.AlgoOrderId, null, leanSymbol, out var entry);
            if (existingOrder == null)
            {
                existingOrder = GetLeanOrder(execution.OrderId, execution.ClientOrderId, leanSymbol, out entry);
            }
            if (existingOrder != null)
            {
                // 这正是 Task 8A 要堵的洞：账本已经认得这单（Intent 或 Acked 都可能），但它是
                // 本进程已经在跟踪的订单，走"跳过"这条早退分支——一旦意图仍是 Intent，NEW
                // 回报正是发单 REST ack 因超时/网络错丢失后唯一补记的机会。已经是 Acked 的
                // 条目不重复调用（RecordAckOrAlarm 内部用传入的 entry 判断）。
                RecordAckOrAlarm(Ledger, entry?.ClientOrderId, execution.OrderId, existingOrder.Id, nameof(OnNewBrokerageOrder), entry);
                return;
            }

            var openOrder = execution.MapExecutionToOpenOrder();
            if (!TryCreateLeanOrder(openOrder, out var order))
            {
                Log.Error($"BinanceBrokerage.OnNewBrokerageOrder(): unsupported order type '{execution.OrderType}' for order {execution.OrderId}");
                return;
            }

            OnNewBrokerageOrderNotification(new NewBrokerageOrderNotificationEventArgs(order));

            // Lean assigns order.Id > 0 when it accepts the notification
            if (order.Id != 0)
            {
                OnOrderEvent(new OrderEvent(order,
                    Time.UnixMillisecondTimeStampToDateTime(execution.TransactionTime),
                    OrderFee.Zero, "Order was submitted outside Lean")
                { Status = OrderStatus.Submitted });
            }
        }

        /// <summary>
        /// Finds the Lean order a brokerage order id belongs to, disambiguated by symbol.
        /// </summary>
        /// <param name="brokerageOrderId">The raw id Binance issued.</param>
        /// <param name="leanSymbol">
        /// The symbol the incoming message is about, or null if it could not be mapped. Broker ids
        /// are only unique WITHIN a brokerage, and when Lean runs several venues behind one
        /// composite brokerage the same id string can exist on two of them. Symbol determines
        /// Market determines venue, so filtering on it makes the match unambiguous without any
        /// engine-side change - the same technique
        /// <c>Engine/TransactionHandlers/ReconcilableBrokerageTransactionHandler.cs:361</c> uses.
        /// </param>
        /// <remarks>
        /// Deliberately <c>FirstOrDefault</c>, not <c>SingleOrDefault</c>. SingleOrDefault THROWS
        /// when two orders share an id, and this runs on the websocket thread inside
        /// <see cref="OnFillOrder"/>, whose catch rethrows - so a collision would not merely
        /// mis-match a fill, it would lose it entirely. Returning one candidate and logging is
        /// strictly better than dropping the message.
        /// </remarks>
        internal virtual Orders.Order GetLeanOrder(string brokerageOrderId, string clientOrderId, Symbol leanSymbol)
            => GetLeanOrder(brokerageOrderId, clientOrderId, leanSymbol, out _);

        /// <summary>
        /// Same resolution as <see cref="GetLeanOrder(string, string, Symbol)"/>, but also hands
        /// back the ledger entry (if the ledger resolved one) so callers on the inbound path can
        /// backfill RecordAck/RecordClosed without a second TryResolve call - <see cref="TryResolve"/>
        /// returns a snapshot, and two calls in the same handler could observe different states.
        /// </summary>
        internal virtual Orders.Order GetLeanOrder(string brokerageOrderId, string clientOrderId, Symbol leanSymbol, out LedgerEntry entry)
        {
            entry = null;

            // Binance may send "0" as the order id for algo orders
            if (string.IsNullOrEmpty(brokerageOrderId) || brokerageOrderId.Equals("0", StringComparison.InvariantCultureIgnoreCase))
            {
                return null;
            }

            var ledger = Ledger;
            if (ledger != null && ledger.TryResolve(MarketName, brokerageOrderId, clientOrderId, out entry)
                && IsThisRunsOrderNumber(ledger, entry, brokerageOrderId))
            {
                if (CachedOrderIDs.TryGetValue(entry.LeanOrderId, out var fromLedger))
                {
                    return fromLedger;
                }

                // CachedOrderIDs is only ever written by THIS process's PlaceOrder — an order
                // collected back from the exchange at startup, or placed by a previous run, is
                // never in it. The ledger recognizing this clOrdId/orderId means this fill DOES
                // belong to a tracked order; falling through to the legacy broker-id match below
                // would silently re-derive the same answer by luck at best, or mis-attribute it at
                // worst. Transactions.GetOrderById returns a Clone(), not the live object identity
                // CachedOrderIDs holds — fine here since every use below only reads it.
                var fromTransactions = _algorithm?.Transactions?.GetOrderById(entry.LeanOrderId);
                if (fromTransactions != null)
                {
                    return fromTransactions;
                }

                Log.Error($"BinanceBrokerage.GetLeanOrder(): ledger resolved broker id {brokerageOrderId} " +
                    $"(clOrdId {clientOrderId}) to lean order {entry.LeanOrderId}, but no such order exists " +
                    "locally — falling back to the legacy broker-id match.");
            }

            var candidates = _algorithm.Transactions.GetOrdersByBrokerageId(brokerageOrderId);
            if (candidates == null)
            {
                return null;
            }
            if (leanSymbol == null)
            {
                // No symbol to filter on (an unmappable brokerage symbol). Still better than
                // throwing: take the first and say so if the choice was ambiguous.
                var byIdOnly = candidates.ToList();
                if (byIdOnly.Count > 1)
                {
                    Log.Error($"BinanceBrokerage.GetLeanOrder(): {byIdOnly.Count} orders share broker id " +
                        $"'{brokerageOrderId}' and no symbol was available to disambiguate; using the first.");
                }
                return byIdOnly.FirstOrDefault();
            }
            return candidates.FirstOrDefault(order => order.Symbol == leanSymbol);
        }

        /// <summary>
        /// clOrdIds already reported this run as belonging to a previous run's entry. Reports arrive
        /// on the user-data-stream thread, so this must be concurrency-safe; only the keys matter.
        /// </summary>
        private readonly ConcurrentDictionary<string, byte> _reportedStaleRunIdKeys = new();

        /// <summary>
        /// clOrdIds already reported this run as "shaped like ours but the ledger doesn't know it".
        /// Same reason as <see cref="_reportedStaleRunIdKeys"/>: one such order fills repeatedly, and
        /// the key must be per-clOrdId so a second bad key is not silenced by the first.
        /// </summary>
        private readonly ConcurrentDictionary<string, byte> _reportedUnknownOwnKeys = new();

        /// <summary>
        /// 一条入站回报解析不到本地订单，有三种成因，处置**完全相反**，所以日志必须能分辨——
        /// 一句 "order not found" 会让「账本损坏 / 第二个引擎在写同一本账」和「有人在币安 App
        /// 手工下了一单」长得一模一样。判据是 <see cref="OrderKeyGenerator.IsOurs"/>：钥匙形状
        /// 只回答"这把钥匙是不是我们发的"，OKX 侧 HandleOrderUpdate 用的是同一条判据。
        ///
        /// 1. 账本认得它，但本地查不到那个订单号 → Rebind 映射失效，成交归属不可信。
        /// 2. 形状是我们的、账本却不认识 → 账本丢了写入，或存在第二个写者：**停机级**，
        ///    走 <see cref="Brokerage.OnMessage"/> 让人看见（Log 会被刷过去；注意不能用
        ///    IResultHandler.BrokerageMessage，那两个实现都是 NOP）。
        /// 3. 不是我们的形状 → App 手工单 / 升级前的裸 id 单，正常收编，不该报警。
        /// </summary>
        private void ReportUnresolvedReport(string clientOrderId, string brokerageOrderId, string algoOrderId,
            LedgerEntry entry, string callerName)
        {
            if (entry != null)
            {
                Log.Error($"BinanceBrokerage.{callerName}(): ledger resolved clOrdId {clientOrderId} " +
                          $"(broker id {brokerageOrderId}) to lean order {entry.LeanOrderId}, but no such order " +
                          "exists locally — the Rebind mapping is stale; do not trust fill attribution");
                return;
            }

            if (OrderKeyGenerator.IsOurs(clientOrderId))
            {
                if (_reportedUnknownOwnKeys.TryAdd(clientOrderId, 0))
                {
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, "UnknownOwnClientOrderId",
                        $"BinanceBrokerage.{callerName}(): clOrdId {clientOrderId} (broker id {brokerageOrderId}) " +
                        "carries our key shape but this run's ledger has no record of it. Two possibilities, and " +
                        "they need opposite responses: grep this id in the ledger's orders.jsonl — if it IS there, " +
                        "the ledger lost a write or a second writer exists (STOP TRADING); if it is NOT, it's a " +
                        "leftover report from a previous run and can be left to reconciliation. " +
                        "(Reported once per client order id per run.)"));
                }
                return;
            }

            // 不是我方形状：Binance App 手工单、升级前的裸 id 单。留一条痕迹，不静默丢。
            Log.Trace($"BinanceBrokerage.{callerName}(): ignoring report not shaped like our client order id — " +
                      $"clOrdId {clientOrderId}, broker id {brokerageOrderId} (AlgoOrderId {algoOrderId}) " +
                      "(manual order placed on the exchange, or a pre-upgrade bare id)");
        }

        /// <summary>
        /// Is this entry's <see cref="LedgerEntry.LeanOrderId"/> meaningful in THIS run?
        ///
        /// LEAN order numbers restart at 1 every run and only entries LEAN adopts this run get
        /// rebound, so an entry left behind by a previous run — one that finished at the venue
        /// during the downtime, so it was never in open orders and never went through Rebind —
        /// still carries the old run's number. Using it resolves to whatever unrelated order holds
        /// that number now; in an arbitrage system that is usually the same symbol, so even the
        /// symbol guard below passes and the fill is booked onto the wrong order in silence.
        /// The contract lives on <see cref="LedgerEntry.RunId"/>.
        ///
        /// Only the ORDER NUMBER is invalidated. The entry itself is still handed back to the
        /// caller, whose RecordAck backfill is keyed on clOrdId — globally unique, run-independent.
        /// </summary>
        private bool IsThisRunsOrderNumber(IOrderLedger ledger, LedgerEntry entry, string brokerageOrderId)
        {
            if (string.Equals(entry.RunId, ledger.RunId, StringComparison.Ordinal))
            {
                return true;
            }

            // An order still alive at the venue but never adopted this run hits this on EVERY report,
            // and Warning reaches the algorithm as an Error through DefaultBrokerageMessageHandler —
            // one error per fill without dedupe. The key must be the clOrdId: a process-wide bool
            // would silence the second stale entry entirely.
            if (_reportedStaleRunIdKeys.TryAdd(entry.ClientOrderId, 0))
            {
                OnMessage(new BrokerageMessageEvent(
                    BrokerageMessageType.Warning,
                    "StaleLedgerRunId",
                    $"BinanceBrokerage.GetLeanOrder(): ledger entry {entry.ClientOrderId} (broker id " +
                    $"{brokerageOrderId}) was written by run '{entry.RunId}', not this run '{ledger.RunId}' — " +
                    $"its LeanOrderId {entry.LeanOrderId} means nothing here, so the report is NOT being " +
                    "attributed through it. This entry was never reconciled at startup; check why " +
                    "OrderLedgerConvergence left it open. (Reported once per client order id per run.)"));
            }
            return false;
        }

        /// <summary>
        /// Adopts a venue-initiated order whose NEW event this run never saw, so its fills reach
        /// the engine account. Spec: Lean docs/superpowers/specs/2026-08-26-unowned-fill-handling.md.
        /// </summary>
        /// <remarks>
        /// ONLY FOR REPORTS THAT ARE NOT OURS. A clOrdId carrying our key shape with no ledger
        /// record is the loudest alarm this system has - a lost ledger write, or a second writer on
        /// the same account. Adopting one would paper over it by inventing a fresh order, so the
        /// key-shape guard here is a safety rule, not an optimisation.
        ///
        /// ADOPT ONCE. A liquidation fills in several reports; the first adopts and the engine
        /// registers the venue order id as BrokerId, so every later report resolves through
        /// <c>GetOrdersByBrokerageId</c> in <see cref="GetLeanOrder(string, string, Symbol, out LedgerEntry)"/>.
        /// The check is repeated here because this method also runs for the FIRST report of an
        /// order whose NEW was seen but whose adoption the engine refused.
        /// </remarks>
        private Orders.Order TryAdoptExternalOrder(Execution data)
        {
            if (data == null || string.IsNullOrEmpty(data.OrderId) || OrderKeyGenerator.IsOurs(data.ClientOrderId))
            {
                return null;
            }

            try
            {
                var existing = _algorithm?.Transactions?.GetOrdersByBrokerageId(data.OrderId);
                if (existing != null)
                {
                    foreach (var candidate in existing)
                    {
                        return candidate;
                    }
                }

                if (!TryCreateLeanOrder(data.MapExecutionToOpenOrder(), out var adopted))
                {
                    Log.Error($"BinanceBrokerage.TryAdoptExternalOrder(): could not build a Lean order for " +
                              $"venue order {data.OrderId} (type '{data.OrderType}'); its fills stay unbooked.");
                    return null;
                }

                OnNewBrokerageOrderNotification(new NewBrokerageOrderNotificationEventArgs(adopted));

                // The engine assigns a positive id only when it accepted the adoption.
                return adopted.Id != 0 ? adopted : null;
            }
            catch (Exception e)
            {
                Log.Error($"BinanceBrokerage.TryAdoptExternalOrder(): venue order {data.OrderId} " +
                          $"could not be adopted: {e.Message}");
                return null;
            }
        }

        /// <summary>
        /// Maps a Binance symbol to its Lean <see cref="Symbol"/>, returning null instead of
        /// throwing when it cannot be mapped - the callers run on the websocket thread and must
        /// not lose a fill over an unrecognized ticker.
        /// </summary>
        private Symbol TryGetLeanSymbol(string brokerageSymbol, SecurityType securityType)
        {
            if (string.IsNullOrEmpty(brokerageSymbol))
            {
                return null;
            }
            try
            {
                return GetSymbolMapper().GetLeanSymbol(brokerageSymbol, securityType, MarketName ?? Market.Binance);
            }
            catch (Exception e)
            {
                Log.Error($"BinanceBrokerage.TryGetLeanSymbol(): could not map '{brokerageSymbol}': {e.Message}");
                return null;
            }
        }
    }
}
