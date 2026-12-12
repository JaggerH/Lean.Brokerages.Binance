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
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Messages;
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;

namespace QuantConnect.Brokerages.Binance.Tests
{
    [TestFixture]
    public class BinanceOrderbookDepthTests
    {
        private const string NonAsciiTicker = "币安人生USDT";

        private sealed class RecordingAggregator : IDataAggregator
        {
            public List<BaseData> Received { get; } = new();

            public void Initialize(DataAggregatorInitializeParameters parameters) { }

            public IEnumerator<BaseData> Add(SubscriptionDataConfig dataConfig, EventHandler newDataAvailableHandler)
                => Enumerable.Empty<BaseData>().GetEnumerator();

            public bool Remove(SubscriptionDataConfig dataConfig) => true;

            public void Update(BaseData input) => Received.Add(input);

            public void Dispose() { }
        }

        [SetUp]
        public void SetUp()
        {
            BrokerageDataService.Reset();
            SymbolPropertiesDatabase.Reset();

            // Register BTCUSDT and non-ASCII 币安人生USDT for both Spot (Crypto) and UM Futures (CryptoFuture)
            // so SymbolPropertiesDatabaseSymbolMapper resolves them deterministically offline.
            VenueSymbolPropertiesSync.Apply("test/binance-orderbook-depth", new[]
            {
                MakeRow("BTCUSDT", SecurityType.Crypto),
                MakeRow("BTCUSDT", SecurityType.CryptoFuture),
                MakeRow(NonAsciiTicker, SecurityType.Crypto),
                MakeRow(NonAsciiTicker, SecurityType.CryptoFuture)
            });
        }

        [TearDown]
        public void TearDown()
        {
            BrokerageDataService.Reset();
            SymbolPropertiesDatabase.Reset();
        }

        private static KeyValuePair<SecurityDatabaseKey, SymbolProperties> MakeRow(string symbol, SecurityType securityType)
            => new(
                new SecurityDatabaseKey(Market.Binance, symbol, securityType),
                new SymbolProperties(symbol, "USDT", 1m, 0.0001m, 0.001m, symbol, 5m, 1, 1, 0.001m));

        private static (BinanceBrokerage Brokerage, RecordingAggregator Aggregator) CreateSpotHarness()
        {
            var brokerage = new BinanceBrokerage();
            var aggregator = new RecordingAggregator();
            typeof(BinanceBrokerage)
                .GetField("_aggregator", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(brokerage, aggregator);
            return (brokerage, aggregator);
        }

        private static WebSocketMessage TextMsg(string json)
            => new(null, new WebSocketClientWrapper.TextMessage { Message = json });

        [TestCase("wss://stream.binance.com:9443/ws", "wss://stream.binance.com:9443/stream")]
        [TestCase("wss://stream.binance.com:9443/ws/", "wss://stream.binance.com:9443/stream")]
        [TestCase("wss://stream.binance.com:9443/WS/", "wss://stream.binance.com:9443/stream")]
        [TestCase("wss://stream.binance.com:9443/stream", "wss://stream.binance.com:9443/stream")]
        [TestCase("wss://demo-stream.binance.com/ws", "wss://demo-stream.binance.com/stream")]
        [TestCase("wss://stream.binance.us:9443/ws", "wss://stream.binance.us:9443/stream")]
        [TestCase("wss://fstream.binance.com/pm/ws", "wss://fstream.binance.com/pm/ws")]
        [TestCase("wss://fstream.binance.com/private/ws", "wss://fstream.binance.com/private/ws")]
        [TestCase("wss://fstream.binance.com/public/ws", "wss://fstream.binance.com/public/ws")]
        [TestCase("wss://fstream.binance.com/market/ws", "wss://fstream.binance.com/market/ws")]
        [TestCase("wss://fstream.binance.com/ws", "wss://fstream.binance.com/ws")]
        [TestCase("wss://dstream.binance.com/ws", "wss://dstream.binance.com/ws")]
        public void NormalizeSpotMarketDataWsUrl_RewritesSpotWsOnly(string input, string expected)
        {
            Assert.AreEqual(expected, BinanceBrokerage.NormalizeSpotMarketDataWsUrl(input));
        }

        [Test]
        public void ChannelSubscribeRequests_IncludeDepth20AndHandleNonAsciiSymbols()
        {
            var quoteSub = new QuoteChannelSubscribeRequest(1, NonAsciiTicker);
            Assert.That(quoteSub.Params, Is.EqualTo(new[] { "币安人生usdt@bookTicker", "币安人生usdt@depth20@100ms" }));

            var quoteUnsub = new QuoteChannelUnsubscribeRequest(2, NonAsciiTicker);
            Assert.That(quoteUnsub.Params, Is.EqualTo(new[] { "币安人生usdt@bookTicker", "币安人生usdt@depth20@100ms" }));

            var tradeAndQuoteSub = new TradeAndQuoteChannelSubscribeRequest(3, NonAsciiTicker, "trade");
            Assert.That(tradeAndQuoteSub.Params, Is.EqualTo(new[] { "币安人生usdt@trade", "币安人生usdt@bookTicker", "币安人生usdt@depth20@100ms" }));

            var tradeAndQuoteUnsub = new TradeAndQuoteChannelUnsubscribeRequest(4, NonAsciiTicker, "trade");
            Assert.That(tradeAndQuoteUnsub.Params, Is.EqualTo(new[] { "币安人生usdt@trade", "币安人生usdt@bookTicker", "币安人生usdt@depth20@100ms" }));
        }

        [TestCase("BTCUSDT", "btcusdt@depth20@100ms")]
        [TestCase(NonAsciiTicker, "币安人生usdt@depth20@100ms")]
        public void SpotCombinedStreamDepth20_EmitsOrderbookAndQuote_AndRecordsLiveness(string expectedTicker, string stream)
        {
            var (brokerage, aggregator) = CreateSpotHarness();

            // Deliberately unsorted bids/asks to verify sorting.
            var payload = $@"{{
                ""stream"": ""{stream}"",
                ""data"": {{
                    ""lastUpdateId"": 55667788,
                    ""bids"": [[""99.50"", ""2.0""], [""100.00"", ""1.5""]],
                    ""asks"": [[""101.00"", ""4.0""], [""100.50"", ""3.0""]]
                }}
            }}";

            brokerage.OnDataMessage(TextMsg(payload), SecurityType.Crypto);

            var book = aggregator.Received.OfType<Orderbook>().Single();
            Assert.AreEqual(expectedTicker, book.Symbol.Value);
            Assert.AreEqual(SecurityType.Crypto, book.Symbol.SecurityType);
            Assert.AreEqual(TickType.Orderbook, book.TickType);
            Assert.AreEqual(MarketDataType.Tick, book.DataType);
            Assert.AreEqual(2, book.Levels);
            Assert.AreEqual(2, book.Bids.Count);
            Assert.AreEqual(2, book.Asks.Count);
            Assert.AreEqual(100.00m, book.Bids[0].Price);
            Assert.AreEqual(1.5m, book.Bids[0].Size);
            Assert.AreEqual(99.50m, book.Bids[1].Price);
            Assert.AreEqual(100.50m, book.Asks[0].Price);
            Assert.AreEqual(3.0m, book.Asks[0].Size);
            Assert.AreEqual(101.00m, book.Asks[1].Price);
            Assert.AreEqual(100.00m, book.BidPrice);
            Assert.AreEqual(1.5m, book.BidSize);
            Assert.AreEqual(100.50m, book.AskPrice);
            Assert.AreEqual(3.0m, book.AskSize);
            Assert.AreEqual(100.25m, book.Value);
            Assert.AreEqual(book.GetMidPrice(), book.Value);

            var quote = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Quote && t is not Orderbook);
            Assert.AreEqual(book.Symbol, quote.Symbol);
            Assert.AreEqual(100.00m, quote.BidPrice);
            Assert.AreEqual(1.5m, quote.BidSize);
            Assert.AreEqual(100.50m, quote.AskPrice);
            Assert.AreEqual(3.0m, quote.AskSize);
            Assert.AreEqual(100.25m, quote.Value);

            var feed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == book.Symbol);
            Assert.AreEqual(55667788L, feed.LastSequenceId);
            Assert.AreNotEqual(default(DateTime), feed.LastMessageUtc);
            Assert.AreNotEqual(default(DateTime), feed.LastChangeUtc);
        }

        [Test]
        public void SpotCombinedStreamWrappedTradeAndBookTicker_EmitTicks_AndRecordLiveness()
        {
            var (brokerage, aggregator) = CreateSpotHarness();

            const string tradeJson = @"{
                ""stream"": ""btcusdt@trade"",
                ""data"": {
                    ""e"": ""trade"",
                    ""E"": 1733994000123,
                    ""s"": ""BTCUSDT"",
                    ""t"": 987654321,
                    ""p"": ""90000.50"",
                    ""q"": ""0.025"",
                    ""T"": 1733994000120,
                    ""m"": true
                }
            }";

            brokerage.OnDataMessage(TextMsg(tradeJson), SecurityType.Crypto);

            var tradeTick = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Trade);
            Assert.AreEqual("BTCUSDT", tradeTick.Symbol.Value);
            Assert.AreEqual(90000.50m, tradeTick.Value);
            Assert.AreEqual(0.025m, tradeTick.Quantity);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(1733994000120), tradeTick.Time);

            var tradeFeed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == tradeTick.Symbol);
            Assert.AreEqual(987654321L, tradeFeed.LastSequenceId);
            Assert.AreNotEqual(default(DateTime), tradeFeed.LastMessageUtc);
            Assert.AreEqual(default(DateTime), tradeFeed.LastChangeUtc, "trade tick has movedTheBook=false");

            const string bookTickerJson = @"{
                ""stream"": ""btcusdt@bookTicker"",
                ""data"": {
                    ""u"": 1122334455,
                    ""s"": ""BTCUSDT"",
                    ""b"": ""90000.10"",
                    ""B"": ""1.25"",
                    ""a"": ""90000.30"",
                    ""A"": ""2.50""
                }
            }";

            brokerage.OnDataMessage(TextMsg(bookTickerJson), SecurityType.Crypto);

            var quoteTick = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Quote && t is not Orderbook);
            Assert.AreEqual(90000.10m, quoteTick.BidPrice);
            Assert.AreEqual(1.25m, quoteTick.BidSize);
            Assert.AreEqual(90000.30m, quoteTick.AskPrice);
            Assert.AreEqual(2.50m, quoteTick.AskSize);
            Assert.AreEqual(90000.20m, quoteTick.Value);

            var updatedFeed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == quoteTick.Symbol);
            Assert.AreEqual(1122334455L, updatedFeed.LastSequenceId);
            Assert.AreNotEqual(default(DateTime), updatedFeed.LastChangeUtc, "bookTicker has movedTheBook=true");
        }

        [TestCase("BTCUSDT")]
        [TestCase(NonAsciiTicker)]
        public void FuturesDepthUpdate_EmitsOrderbookAndQuote_AndRecordsLiveness(string ticker)
        {
            var (brokerage, aggregator) = CreateSpotHarness();

            var payload = $@"{{
                ""e"": ""depthUpdate"",
                ""E"": 1733994000500,
                ""T"": 1733994000495,
                ""s"": ""{ticker}"",
                ""U"": 700001,
                ""u"": 700020,
                ""pu"": 700000,
                ""b"": [[""10.20"", ""50""], [""10.10"", ""80""]],
                ""a"": [[""10.30"", ""60""], [""10.40"", ""90""]]
            }}";

            brokerage.OnDataMessage(TextMsg(payload), SecurityType.CryptoFuture);

            var book = aggregator.Received.OfType<Orderbook>().Single();
            Assert.AreEqual(ticker, book.Symbol.Value);
            Assert.AreEqual(SecurityType.CryptoFuture, book.Symbol.SecurityType);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(1733994000495), book.Time);
            Assert.AreEqual(2, book.Levels);
            Assert.AreEqual(10.20m, book.BidPrice);
            Assert.AreEqual(50m, book.BidSize);
            Assert.AreEqual(10.30m, book.AskPrice);
            Assert.AreEqual(60m, book.AskSize);
            Assert.AreEqual(10.25m, book.Value);

            var quote = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Quote && t is not Orderbook);
            Assert.AreEqual(book.Symbol, quote.Symbol);
            Assert.AreEqual(book.Time, quote.Time);
            Assert.AreEqual(10.20m, quote.BidPrice);
            Assert.AreEqual(10.30m, quote.AskPrice);

            var feed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == book.Symbol);
            Assert.AreEqual(700020L, feed.LastSequenceId);
            Assert.AreNotEqual(default(DateTime), feed.LastMessageUtc);
            Assert.AreNotEqual(default(DateTime), feed.LastChangeUtc);
        }

        [Test]
        public void OrderbookDepth_FiltersZeroSizeLevels_AndEmptyBookDoesNotCrash()
        {
            var (brokerage, aggregator) = CreateSpotHarness();

            const string filteredPayload = @"{
                ""e"": ""depthUpdate"",
                ""E"": 1733994001000,
                ""s"": ""BTCUSDT"",
                ""u"": 800001,
                ""b"": [[""100.00"", ""0""], [""99.90"", ""2.5""], [""0"", ""5.0""]],
                ""a"": [[""100.10"", ""0.000""], [""100.20"", ""1.5""]]
            }";

            brokerage.OnDataMessage(TextMsg(filteredPayload), SecurityType.CryptoFuture);

            var book = aggregator.Received.OfType<Orderbook>().Single();
            Assert.AreEqual(1, book.Bids.Count);
            Assert.AreEqual(99.90m, book.Bids[0].Price);
            Assert.AreEqual(2.5m, book.Bids[0].Size);
            Assert.AreEqual(1, book.Asks.Count);
            Assert.AreEqual(100.20m, book.Asks[0].Price);
            Assert.AreEqual(1.5m, book.Asks[0].Size);
            Assert.AreEqual(1, book.Levels);
            Assert.AreEqual(Time.UnixMillisecondTimeStampToDateTime(1733994001000), book.Time,
                "falls back to E when T is absent");

            aggregator.Received.Clear();

            const string emptyPayload = @"{
                ""stream"": ""btcusdt@depth20@100ms"",
                ""data"": {
                    ""lastUpdateId"": 800002,
                    ""bids"": [[""100.00"", ""0""]],
                    ""asks"": []
                }
            }";

            Assert.DoesNotThrow(() => brokerage.OnDataMessage(TextMsg(emptyPayload), SecurityType.Crypto));

            var emptyBook = aggregator.Received.OfType<Orderbook>().Single();
            Assert.AreEqual(0, emptyBook.Bids.Count);
            Assert.AreEqual(0, emptyBook.Asks.Count);
            Assert.AreEqual(0, emptyBook.Levels);
            Assert.AreEqual(0m, emptyBook.Value);
            Assert.IsEmpty(aggregator.Received.OfType<Tick>().Where(t => t is not Orderbook),
                "empty book must not emit a zero-priced Quote tick");

            var feed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == emptyBook.Symbol);
            Assert.AreEqual(800002L, feed.LastSequenceId);
        }

        [Test]
        public void FuturesUnwrappedAggTradeAndBookTicker_EmitTicks_AndRecordLiveness()
        {
            var (brokerage, aggregator) = CreateSpotHarness();

            const string aggTradeJson = @"{
                ""e"": ""aggTrade"",
                ""E"": 1733994002000,
                ""a"": 5933014,
                ""s"": ""BTCUSDT"",
                ""p"": ""90100.25"",
                ""q"": ""0.5"",
                ""f"": 100,
                ""l"": 105,
                ""T"": 1733994001995,
                ""m"": false
            }";

            brokerage.OnDataMessage(TextMsg(aggTradeJson), SecurityType.CryptoFuture);

            var tradeTick = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Trade);
            Assert.AreEqual(SecurityType.CryptoFuture, tradeTick.Symbol.SecurityType);
            Assert.AreEqual(90100.25m, tradeTick.Value);
            Assert.AreEqual(0.5m, tradeTick.Quantity);

            var tradeFeed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == tradeTick.Symbol);
            Assert.AreEqual(5933014L, tradeFeed.LastSequenceId);
            Assert.AreEqual(default(DateTime), tradeFeed.LastChangeUtc);

            const string bookTickerJson = @"{
                ""e"": ""bookTicker"",
                ""u"": 400900217,
                ""s"": ""BTCUSDT"",
                ""b"": ""90100.00"",
                ""B"": ""3.0"",
                ""a"": ""90100.50"",
                ""A"": ""4.0""
            }";

            brokerage.OnDataMessage(TextMsg(bookTickerJson), SecurityType.CryptoFuture);

            var quoteTick = aggregator.Received.OfType<Tick>().Single(t => t.TickType == TickType.Quote && t is not Orderbook);
            Assert.AreEqual(90100.00m, quoteTick.BidPrice);
            Assert.AreEqual(90100.50m, quoteTick.AskPrice);

            var quoteFeed = BrokerageDataService.Instance.GetMarketDataFeeds().Single(f => f.Symbol == quoteTick.Symbol);
            Assert.AreEqual(400900217L, quoteFeed.LastSequenceId);
            Assert.AreNotEqual(default(DateTime), quoteFeed.LastChangeUtc);
        }
    }
}
