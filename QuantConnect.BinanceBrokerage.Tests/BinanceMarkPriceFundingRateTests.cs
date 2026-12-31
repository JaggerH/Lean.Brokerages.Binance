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
using System.Reflection;
using Moq;
using Newtonsoft.Json.Linq;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Data;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;

namespace QuantConnect.Brokerages.Binance.Tests
{
    [TestFixture]
    public class BinanceMarkPriceFundingRateTests
    {
        private const string NonAsciiTicker = "币安人生USDT";

        [SetUp]
        public void SetUp()
        {
            BrokerageDataService.Reset();
            SymbolPropertiesDatabase.Reset();

            var rows = new List<KeyValuePair<SecurityDatabaseKey, SymbolProperties>>
            {
                MakeRow("BTCUSDT", SecurityType.Crypto),
                MakeRow("BTCUSDT", SecurityType.CryptoFuture),
                MakeRow("ETHUSDT", SecurityType.CryptoFuture),
                MakeRow(NonAsciiTicker, SecurityType.Crypto),
                MakeRow(NonAsciiTicker, SecurityType.CryptoFuture)
            };

            for (var i = 1; i <= 168; i++)
            {
                rows.Add(MakeRow($"SYM{i}USDT", SecurityType.CryptoFuture));
            }

            VenueSymbolPropertiesSync.Apply("test/binance-markprice-funding", rows);
        }

        [TearDown]
        public void TearDown()
        {
            BrokerageDataService.Reset();
            SymbolPropertiesDatabase.Reset();
        }

        private static KeyValuePair<SecurityDatabaseKey, SymbolProperties> MakeRow(
            string symbol, SecurityType securityType, string quoteCurrency = "USDT")
            => new(
                new SecurityDatabaseKey(Market.Binance, symbol, securityType),
                new SymbolProperties(symbol, quoteCurrency, 1m, 0.0001m, 0.001m, symbol, 5m, 1, 1, 0.001m));

        private static WebSocketMessage TextMsg(string json)
            => new(null, new WebSocketClientWrapper.TextMessage { Message = json });

        private static T GetPrivateField<T>(object target, string fieldName)
        {
            var type = target.GetType();
            while (type != null)
            {
                var field = type.GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
                if (field != null)
                {
                    return (T)field.GetValue(target);
                }
                type = type.BaseType;
            }
            throw new MissingFieldException(target.GetType().FullName, fieldName);
        }

        private static Dictionary<TickType, DataQueueHandlerSubscriptionManager> GetSubscriptionManagers(BinanceBrokerage brokerage)
        {
            var prop = typeof(BinanceBrokerage).GetProperty(
                "SubscriptionManagers",
                BindingFlags.Instance | BindingFlags.NonPublic);
            return (Dictionary<TickType, DataQueueHandlerSubscriptionManager>)prop.GetValue(brokerage);
        }

        [Test]
        public void FuturesTradeAndMarkPriceRequests_SerializeExpectedJsonAndLowercaseSymbols()
        {
            var sub = new FuturesTradeAndMarkPriceChannelSubscribeRequest(1, "BTCUSDT", "aggTrade");
            Assert.AreEqual(
                @"{""method"":""SUBSCRIBE"",""params"":[""btcusdt@aggTrade"",""btcusdt@markPrice""],""id"":1}",
                sub.ToJson());

            var unsub = new FuturesTradeAndMarkPriceChannelUnsubscribeRequest(2, "BTCUSDT", "aggTrade");
            Assert.AreEqual(
                @"{""method"":""UNSUBSCRIBE"",""params"":[""btcusdt@aggTrade"",""btcusdt@markPrice""],""id"":2}",
                unsub.ToJson());

            var nonAsciiSub = new FuturesTradeAndMarkPriceChannelSubscribeRequest(3, NonAsciiTicker, "aggTrade");
            Assert.That(nonAsciiSub.Params, Is.EqualTo(new[] { "币安人生usdt@aggTrade", "币安人生usdt@markPrice" }));

            var nonAsciiUnsub = new FuturesTradeAndMarkPriceChannelUnsubscribeRequest(4, NonAsciiTicker, "aggTrade");
            Assert.That(nonAsciiUnsub.Params, Is.EqualTo(new[] { "币安人生usdt@aggTrade", "币安人生usdt@markPrice" }));
        }

        [Test]
        public void OnDataMessage_RawMarkPriceUpdate_EmitsFundingRateUpdatedAndPremiumChanged()
        {
            var brokerage = new BinanceFuturesBrokerage();
            var fundingEvents = new List<BrokerageDataService.FundingRateUpdatedEventArgs>();
            var premiumEvents = new List<BrokerageDataService.PremiumChangedEventArgs>();
            BrokerageDataService.Instance.FundingRateUpdated += (_, e) => fundingEvents.Add(e);
            BrokerageDataService.Instance.PremiumChanged += (_, e) => premiumEvents.Add(e);

            const long eventTimeMs = 1798678815000L;
            const long nextFundingMs = 1798704000000L;
            const string payload = @"{
                ""e"": ""markPriceUpdate"",
                ""E"": 1798678815000,
                ""s"": ""BTCUSDT"",
                ""p"": ""51174.75885271"",
                ""ap"": ""51174.75885271"",
                ""P"": ""50876.94826259"",
                ""i"": ""51172.28674419"",
                ""r"": ""0.00010000"",
                ""T"": 1798704000000,
                ""st"": 1
            }";

            brokerage.OnDataMessage(TextMsg(payload), SecurityType.CryptoFuture);

            Assert.AreEqual(1, fundingEvents.Count);
            var ev = fundingEvents[0];
            Assert.AreEqual("BTCUSDT", ev.Symbol.Value);
            Assert.AreEqual(SecurityType.CryptoFuture, ev.Symbol.SecurityType);
            Assert.AreEqual(Market.Binance, ev.Symbol.ID.Market);

            var expectedNextFunding = Time.UnixMillisecondTimeStampToDateTime(nextFundingMs);
            var expectedEventTime = Time.UnixMillisecondTimeStampToDateTime(eventTimeMs);
            var expectedPremium = (51174.75885271m - 51172.28674419m) / 51172.28674419m;

            Assert.AreEqual(0.0001m, ev.Entry.CurrentRate);
            Assert.AreEqual(expectedNextFunding, ev.Entry.SettlementTime);
            Assert.AreEqual(expectedNextFunding, ev.Entry.NextSettlementTime);
            Assert.AreEqual(expectedEventTime, ev.Entry.UpdatedAt);
            Assert.AreEqual(expectedPremium, ev.Entry.PremiumIndex);
            Assert.AreEqual(0m, ev.Entry.SettledRate);
            Assert.IsNull(ev.Entry.SettState);

            Assert.AreEqual(1, premiumEvents.Count);
            Assert.AreEqual(ev.Symbol, premiumEvents[0].Symbol);
            Assert.AreEqual(expectedPremium, premiumEvents[0].PremiumIndex);
            Assert.AreEqual(expectedEventTime, premiumEvents[0].Timestamp);
        }

        [Test]
        public void OnDataMessage_CombinedStreamMarkPriceUpdate_EmitsFundingRateUpdated()
        {
            var brokerage = new BinancePortfolioMarginBrokerage();
            var fundingEvents = new List<BrokerageDataService.FundingRateUpdatedEventArgs>();
            BrokerageDataService.Instance.FundingRateUpdated += (_, e) => fundingEvents.Add(e);

            const long eventTimeMs = 1798678818000L;
            const long nextFundingMs = 1798689600000L;
            const string payload = @"{
                ""stream"": ""ethusdt@markPrice"",
                ""data"": {
                    ""e"": ""markPriceUpdate"",
                    ""E"": 1798678818000,
                    ""s"": ""ETHUSDT"",
                    ""p"": ""2995.50"",
                    ""i"": ""3000.00"",
                    ""P"": ""2996.00"",
                    ""r"": ""-0.00025000"",
                    ""T"": 1798689600000
                }
            }";

            brokerage.OnDataMessage(TextMsg(payload), SecurityType.CryptoFuture);

            Assert.AreEqual(1, fundingEvents.Count);
            var ev = fundingEvents[0];
            Assert.AreEqual("ETHUSDT", ev.Symbol.Value);
            Assert.AreEqual(SecurityType.CryptoFuture, ev.Symbol.SecurityType);
            Assert.AreEqual(-0.00025m, ev.Entry.CurrentRate);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(nextFundingMs), ev.Entry.SettlementTime);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(nextFundingMs), ev.Entry.NextSettlementTime);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(eventTimeMs), ev.Entry.UpdatedAt);
            Assert.AreEqual((2995.50m - 3000.00m) / 3000.00m, ev.Entry.PremiumIndex);
            Assert.AreEqual(0m, ev.Entry.SettledRate);
            Assert.IsNull(ev.Entry.SettState);
        }

        [Test]
        public void OnDataMessage_MarkPriceUpdateWithZeroIndexPriceOrMissingEventTime_HandledDefensively()
        {
            var brokerage = new BinanceFuturesBrokerage();
            var fundingEvents = new List<BrokerageDataService.FundingRateUpdatedEventArgs>();
            BrokerageDataService.Instance.FundingRateUpdated += (_, e) => fundingEvents.Add(e);

            var before = DateTime.UtcNow.AddSeconds(-2);
            const string payload = @"{
                ""e"": ""markPriceUpdate"",
                ""s"": ""BTCUSDT"",
                ""p"": ""50000.00"",
                ""i"": ""0"",
                ""r"": ""0.00000000"",
                ""T"": 1798704000000
            }";

            Assert.DoesNotThrow(() => brokerage.OnDataMessage(TextMsg(payload), SecurityType.CryptoFuture));
            var after = DateTime.UtcNow.AddSeconds(2);

            Assert.AreEqual(1, fundingEvents.Count);
            var ev = fundingEvents[0];
            Assert.AreEqual(0m, ev.Entry.CurrentRate);
            Assert.AreEqual(0m, ev.Entry.PremiumIndex, "indexPrice == 0 must not divide by zero");
            Assert.That(ev.Entry.UpdatedAt, Is.InRange(before, after), "missing E falls back to DateTime.UtcNow");
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(1798704000000L), ev.Entry.NextSettlementTime);
            Assert.AreEqual(0m, ev.Entry.SettledRate);
            Assert.IsNull(ev.Entry.SettState);
        }

        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""r"":""0.0001"",""T"":1798704000000}", TestName = "MissingSymbol")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":"""",""r"":""0.0001"",""T"":1798704000000}", TestName = "EmptySymbol")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":{},""r"":""0.0001"",""T"":1798704000000}", TestName = "NonStringSymbol")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""T"":1798704000000}", TestName = "MissingFundingRate")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":"""",""T"":1798704000000}", TestName = "EmptyFundingRate")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""NaN"",""T"":1798704000000}", TestName = "NaNFundingRate")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""abc"",""T"":1798704000000}", TestName = "NonNumericFundingRate")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""0.0001""}", TestName = "MissingNextFundingTime")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""0.0001"",""T"":0}", TestName = "ZeroNextFundingTime")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""0.0001"",""T"":-1000}", TestName = "NegativeNextFundingTime")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""0.0001"",""T"":""not-a-timestamp""}", TestName = "NonNumericNextFundingTime")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""BTCUSDT"",""r"":""0.0001"",""T"":999999999999999999}", TestName = "OutOfRangeNextFundingTime")]
        [TestCase(@"{""e"":""markPriceUpdate"",""E"":1798678815000,""s"":""UNMAPPEDXYZUSDT"",""r"":""0.0001"",""T"":1798704000000}", TestName = "UnmappedSymbol")]
        public void OnDataMessage_MalformedMarkPricePayload_DoesNotThrowOrEmit(string payload)
        {
            var brokerage = new BinanceFuturesBrokerage();
            var fundingEvents = new List<BrokerageDataService.FundingRateUpdatedEventArgs>();
            BrokerageDataService.Instance.FundingRateUpdated += (_, e) => fundingEvents.Add(e);

            Assert.DoesNotThrow(() => brokerage.OnDataMessage(TextMsg(payload), SecurityType.CryptoFuture));
            Assert.IsEmpty(fundingEvents);
        }

        [Test]
        public void OnDataMessage_MarkPriceOnSpotSecurityType_DoesNotEmit()
        {
            var brokerage = new BinanceBrokerage();
            var fundingEvents = new List<BrokerageDataService.FundingRateUpdatedEventArgs>();
            BrokerageDataService.Instance.FundingRateUpdated += (_, e) => fundingEvents.Add(e);

            const string payload = @"{
                ""e"": ""markPriceUpdate"",
                ""E"": 1798678815000,
                ""s"": ""BTCUSDT"",
                ""p"": ""51174.75"",
                ""i"": ""51172.28"",
                ""r"": ""0.00010000"",
                ""T"": 1798704000000
            }";

            Assert.DoesNotThrow(() => brokerage.OnDataMessage(TextMsg(payload), SecurityType.Crypto));
            Assert.IsEmpty(fundingEvents);
        }

        [Test]
        public void BinanceFuturesBrokerage_TradeManagerSubscribesAndUnsubscribesAggTradeAndMarkPrice_With100SymbolCap()
        {
            using var brokerage = new BinanceFuturesBrokerage(
                "", "", "https://fapi.binance.com", "wss://fstream.binance.com/private/ws", null, null, null);

            var managers = GetSubscriptionManagers(brokerage);
            var tradeManager = (BrokerageMultiWebSocketSubscriptionManager)managers[TickType.Trade];
            var quoteManager = (BrokerageMultiWebSocketSubscriptionManager)managers[TickType.Quote];

            var tradeUrl = GetPrivateField<string>(tradeManager, "_webSocketUrl");
            var quoteUrl = GetPrivateField<string>(quoteManager, "_webSocketUrl");
            var tradeMaxSymbols = GetPrivateField<int>(tradeManager, "_maximumSymbolsPerWebSocket");
            var quoteMaxSymbols = GetPrivateField<int>(quoteManager, "_maximumSymbolsPerWebSocket");

            Assert.AreEqual("wss://fstream.binance.com/market/ws", tradeUrl);
            Assert.AreEqual("wss://fstream.binance.com/public/ws", quoteUrl);
            Assert.LessOrEqual(tradeMaxSymbols, 100, "2 streams/symbol (aggTrade + markPrice) must fit inside Binance 200-stream cap");
            Assert.AreEqual(100, tradeMaxSymbols);
            Assert.AreEqual(100, quoteMaxSymbols);

            var sent = new List<string>();
            var ws = new Mock<IWebSocket>();
            ws.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(sent.Add);

            var btcPerp = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
            var subFunc = GetPrivateField<Func<IWebSocket, Symbol, bool>>(tradeManager, "_subscribeFunc");
            var unsubFunc = GetPrivateField<Func<IWebSocket, Symbol, bool>>(tradeManager, "_unsubscribeFunc");

            Assert.IsTrue(subFunc(ws.Object, btcPerp));
            Assert.IsTrue(unsubFunc(ws.Object, btcPerp));

            Assert.AreEqual(2, sent.Count);
            var subJson = JObject.Parse(sent[0]);
            Assert.AreEqual("SUBSCRIBE", subJson["method"]?.Value<string>());
            Assert.That(subJson["params"]?.ToObject<string[]>(), Is.EqualTo(new[] { "btcusdt@aggTrade", "btcusdt@markPrice" }));

            var unsubJson = JObject.Parse(sent[1]);
            Assert.AreEqual("UNSUBSCRIBE", unsubJson["method"]?.Value<string>());
            Assert.That(unsubJson["params"]?.ToObject<string[]>(), Is.EqualTo(new[] { "btcusdt@aggTrade", "btcusdt@markPrice" }));
        }

        [Test]
        public void BinancePortfolioMarginBrokerage_FuturesTradeManagerRoutesToMarketWs_SubscribesMarkPrice_AndCapsAt100()
        {
            using var brokerage = new BinancePortfolioMarginBrokerage(
                "", "", "https://papi.binance.com", "wss://fstream.binance.com/pm/ws",
                "https://api.binance.com", "wss://stream.binance.com:9443/ws",
                "https://fapi.binance.com", "wss://fstream.binance.com/ws",
                null, null, null);

            var futuresManagers = GetPrivateField<Dictionary<TickType, DataQueueHandlerSubscriptionManager>>(brokerage, "_futuresManagers");
            var spotManagers = GetPrivateField<Dictionary<TickType, DataQueueHandlerSubscriptionManager>>(brokerage, "_spotManagers");

            var futuresTrade = (BrokerageMultiWebSocketSubscriptionManager)futuresManagers[TickType.Trade];
            var futuresQuote = (BrokerageMultiWebSocketSubscriptionManager)futuresManagers[TickType.Quote];
            var spotManager = (BrokerageMultiWebSocketSubscriptionManager)spotManagers[TickType.Trade];

            Assert.AreEqual("wss://fstream.binance.com/market/ws", GetPrivateField<string>(futuresTrade, "_webSocketUrl"),
                "PM futures trade+markPrice must route to /market/ws because /ws silently drops aggTrade and markPrice");
            Assert.AreEqual("wss://fstream.binance.com/public/ws", GetPrivateField<string>(futuresQuote, "_webSocketUrl"));

            var futuresTradeMaxSymbols = GetPrivateField<int>(futuresTrade, "_maximumSymbolsPerWebSocket");
            Assert.LessOrEqual(futuresTradeMaxSymbols, 100);
            Assert.AreEqual(100, futuresTradeMaxSymbols);

            var sentFutures = new List<string>();
            var futuresWs = new Mock<IWebSocket>();
            futuresWs.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(sentFutures.Add);

            var btcPerp = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);
            var futuresSub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(futuresTrade, "_subscribeFunc");
            var futuresUnsub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(futuresTrade, "_unsubscribeFunc");

            Assert.IsTrue(futuresSub(futuresWs.Object, btcPerp));
            Assert.IsTrue(futuresUnsub(futuresWs.Object, btcPerp));

            Assert.AreEqual(2, sentFutures.Count);
            Assert.That(JObject.Parse(sentFutures[0])["params"]?.ToObject<string[]>(),
                Is.EqualTo(new[] { "btcusdt@aggTrade", "btcusdt@markPrice" }));
            Assert.That(JObject.Parse(sentFutures[1])["params"]?.ToObject<string[]>(),
                Is.EqualTo(new[] { "btcusdt@aggTrade", "btcusdt@markPrice" }));

            // Spot manager under PM must NOT subscribe to markPrice
            var sentSpot = new List<string>();
            var spotWs = new Mock<IWebSocket>();
            spotWs.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(sentSpot.Add);

            var btcSpot = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
            var spotSub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(spotManager, "_subscribeFunc");
            Assert.IsTrue(spotSub(spotWs.Object, btcSpot));

            var spotParams = JObject.Parse(sentSpot.Single())["params"]?.ToObject<string[]>();
            Assert.That(spotParams, Does.Not.Contain("btcusdt@markPrice"));
            Assert.That(spotParams, Is.EqualTo(new[] { "btcusdt@trade", "btcusdt@bookTicker", "btcusdt@depth20@100ms" }));
        }

        [Test]
        public void SpotAndCoinFuturesBrokerages_DoNotSubscribeMarkPrice()
        {
            using var spotBrokerage = new BinanceBrokerage(
                "", "", "https://api.binance.com", "wss://stream.binance.com:9443/ws",
                "wss://ws-api.binance.com:9443/ws-api/v3", null, null, null);

            var spotManagers = GetSubscriptionManagers(spotBrokerage);
            var spotManager = (BrokerageMultiWebSocketSubscriptionManager)spotManagers[TickType.Trade];
            var spotSub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(spotManager, "_subscribeFunc");
            var spotUnsub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(spotManager, "_unsubscribeFunc");

            var sentSpot = new List<string>();
            var spotWs = new Mock<IWebSocket>();
            spotWs.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(sentSpot.Add);

            var btcSpot = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
            Assert.IsTrue(spotSub(spotWs.Object, btcSpot));
            Assert.IsTrue(spotUnsub(spotWs.Object, btcSpot));

            foreach (var raw in sentSpot)
            {
                var streams = JObject.Parse(raw)["params"]?.ToObject<string[]>();
                Assert.That(streams, Does.Not.Contain("btcusdt@markPrice"));
            }

            using var coinBrokerage = new BinanceCoinFuturesBrokerage(
                "", "", "https://dapi.binance.com", "wss://dstream.binance.com/ws", null, null, null);

            var coinManagers = GetSubscriptionManagers(coinBrokerage);
            var coinManager = (BrokerageMultiWebSocketSubscriptionManager)coinManagers[TickType.Trade];
            var coinSub = GetPrivateField<Func<IWebSocket, Symbol, bool>>(coinManager, "_subscribeFunc");

            var sentCoin = new List<string>();
            var coinWs = new Mock<IWebSocket>();
            coinWs.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(sentCoin.Add);

            var btcCoin = Symbol.Create("BTCUSD", SecurityType.CryptoFuture, Market.Binance);
            Assert.IsTrue(coinSub(coinWs.Object, btcCoin));

            var coinParams = JObject.Parse(sentCoin.Single())["params"]?.ToObject<string[]>();
            Assert.That(coinParams, Is.EqualTo(new[] { "btcusd_perp@aggTrade", "btcusd_perp@bookTicker", "btcusd_perp@depth20@100ms" }));
        }

        [TestCase("wss://fstream.binance.com/private/ws", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/private/ws", "public", "wss://fstream.binance.com/public/ws")]
        [TestCase("wss://fstream.binance.com/private/ws/", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binancefuture.com/private/ws", "market", "wss://fstream.binancefuture.com/market/ws")]
        [TestCase("wss://fstream.binance.com", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/", "public", "wss://fstream.binance.com/public/ws")]
        [TestCase("wss://fstream.binance.com/ws", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/ws/", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/ws", "public", "wss://fstream.binance.com/public/ws")]
        [TestCase("wss://fstream.binance.com/stream", "market", "wss://fstream.binance.com/market/stream")]
        [TestCase("wss://fstream.binance.com/market/ws", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/public/ws", "market", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/market/ws", "public", "wss://fstream.binance.com/public/ws")]
        [TestCase("wss://stream.binancefuture.com/ws", "market", "wss://stream.binancefuture.com/market/ws")]
        [TestCase("wss://stream.binancefuture.com/ws", "public", "wss://stream.binancefuture.com/public/ws")]
        [TestCase("wss://demo-fstream.binance.com/ws", "market", "wss://demo-fstream.binance.com/market/ws")]
        [TestCase("wss://dstream.binance.com/ws", "market", "wss://dstream.binance.com/ws")]
        [TestCase("wss://dstream.binancefuture.com/ws", "market", "wss://dstream.binancefuture.com/ws")]
        [TestCase("wss://stream.binance.com:9443/ws", "market", "wss://stream.binance.com:9443/ws")]
        [TestCase("wss://proxy.local:8443/binance/private/ws/", "market", "wss://proxy.local:8443/binance/market/ws")]
        [TestCase("wss://proxy.local:8443/binance/private/stream/?foo=bar", "market", "wss://proxy.local:8443/binance/market/stream?foo=bar")]
        [TestCase("wss://localhost:9443/ws?tag=/private/x", "market", "wss://localhost:9443/ws?tag=/private/x")]
        [TestCase("", "market", "")]
        [TestCase("wss://localhost:9443/ws", "market", "wss://localhost:9443/ws")]
        public void NormalizeFuturesMarketDataWsUrl_RoutesUsdmStreamsToCorrectCategory(string input, string category, string expected)
        {
            Assert.AreEqual(expected, BinanceBrokerage.NormalizeFuturesMarketDataWsUrl(input, category));
        }

        [TestCase("wss://stream.binancefuture.com/ws")]
        [TestCase("wss://demo-fstream.binance.com/ws")]
        public void NormalizeSpotMarketDataWsUrl_LeavesUsdmFuturesTestnetAndDemoHostsUnchanged(string input)
        {
            Assert.AreEqual(input, BinanceBrokerage.NormalizeSpotMarketDataWsUrl(input));
        }

        [Test]
        public void FuturesTradeManager_Spans168SymbolsAcrossTwoConnections_NeverExceeding200StreamsPerConnection()
        {
            using var brokerage = new BinanceFuturesBrokerage(
                "", "", "https://fapi.binance.com", "wss://fstream.binance.com/private/ws", null, null, null);

            // Replace the production 330ms/msg WS rate gate with an unthrottled gate for fast offline testing.
            var rateGateField = typeof(BinanceBrokerage).GetField("_webSocketRateLimiter", BindingFlags.Instance | BindingFlags.NonPublic);
            var originalGate = (IDisposable)rateGateField.GetValue(brokerage);
            rateGateField.SetValue(brokerage, new QuantConnect.Util.RateGate(1000, TimeSpan.FromMilliseconds(1)));
            originalGate.Dispose();

            var managers = GetSubscriptionManagers(brokerage);
            var tradeManager = (BrokerageMultiWebSocketSubscriptionManager)managers[TickType.Trade];

            var maxSymbolsPerWs = GetPrivateField<int>(tradeManager, "_maximumSymbolsPerWebSocket");
            var maxConnections = GetPrivateField<int>(tradeManager, "_maximumWebSocketConnections");
            Assert.AreEqual(100, maxSymbolsPerWs);
            Assert.AreEqual(0, maxConnections, "default maximumWebSocketConnections=0 auto-scales across multiple connections");

            // Pre-populate 2 open fake connections into _webSocketEntries and run the real
            // GetWebSocketForSymbol + _subscribeFunc path across 168 symbols (336 streams total)
            // to prove no connection exceeds 100 symbols (200 streams).
            var entries = GetPrivateField<List<BrokerageMultiWebSocketEntry>>(tradeManager, "_webSocketEntries");
            var ws1Streams = new List<string>();
            var ws2Streams = new List<string>();

            var ws1 = new Mock<IWebSocket>();
            ws1.SetupGet(w => w.IsOpen).Returns(true);
            ws1.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(msg =>
                ws1Streams.AddRange(JObject.Parse(msg)["params"].ToObject<string[]>()));

            var ws2 = new Mock<IWebSocket>();
            ws2.SetupGet(w => w.IsOpen).Returns(true);
            ws2.Setup(w => w.Send(It.IsAny<string>())).Callback<string>(msg =>
                ws2Streams.AddRange(JObject.Parse(msg)["params"].ToObject<string[]>()));

            entries.Add(new BrokerageMultiWebSocketEntry(ws1.Object));
            entries.Add(new BrokerageMultiWebSocketEntry(ws2.Object));

            var subscribeMethod = typeof(BrokerageMultiWebSocketSubscriptionManager).GetMethod(
                "Subscribe",
                BindingFlags.Instance | BindingFlags.NonPublic,
                null,
                new[] { typeof(IEnumerable<Symbol>), typeof(TickType) },
                null);

            var symbols = Enumerable.Range(1, 168)
                .Select(i => Symbol.Create($"SYM{i}USDT", SecurityType.CryptoFuture, Market.Binance))
                .ToList();

            var result = (bool)subscribeMethod.Invoke(tradeManager, new object[] { symbols, TickType.Trade });
            Assert.IsTrue(result);

            Assert.AreEqual(168, entries.Sum(e => e.SymbolCount));
            Assert.IsTrue(entries.All(e => e.SymbolCount <= 100), "every connection must stay <= 100 symbols");
            Assert.IsTrue(entries.All(e => e.SymbolCount > 0), "168 symbols must span both connections");
            Assert.LessOrEqual(ws1Streams.Count, 200, "conn 1 must stay <= 200 streams");
            Assert.LessOrEqual(ws2Streams.Count, 200, "conn 2 must stay <= 200 streams");
            Assert.AreEqual(336, ws1Streams.Count + ws2Streams.Count);
            Assert.AreEqual(168, ws1Streams.Concat(ws2Streams).Count(s => s.EndsWith("@aggTrade")));
            Assert.AreEqual(168, ws1Streams.Concat(ws2Streams).Count(s => s.EndsWith("@markPrice")));
        }
    }
}
