using System;
using System.Collections.Generic;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Orders;

namespace QuantConnect.Tests.Brokerages.Binance
{
    [TestFixture]
    public class BinancePortfolioMarginRestApiClientTests
    {
        private static readonly Symbol Spot = Symbol.Create("BTCUSDT", SecurityType.Crypto, Market.Binance);
        private static readonly Symbol Perp = Symbol.Create("BTCUSDT", SecurityType.CryptoFuture, Market.Binance);

        [Test]
        public void ProductIsDecidedBySecurityType()
        {
            Assert.AreEqual("margin", BinancePortfolioMarginRestApiClient.ProductOf(SecurityType.Crypto));
            Assert.AreEqual("um", BinancePortfolioMarginRestApiClient.ProductOf(SecurityType.CryptoFuture));
            Assert.Throws<NotSupportedException>(() => BinancePortfolioMarginRestApiClient.ProductOf(SecurityType.CryptoOption));
        }

        [Test]
        public void EveryPathBearingMethodIsRoutedByProduct()
        {
            // The base class builds paths off one ApiPrefix. Every such method must be overridden
            // here, or a call falls through to a papi path that does not exist.
            var probe = new Probe();
            Assert.AreEqual("/papi/v1", probe.Prefix);
            Assert.AreEqual("margin/order", probe.EndpointFor(new LimitOrder(Spot, 1m, 100m, DateTime.UtcNow)));
            Assert.AreEqual("um/order", probe.EndpointFor(new LimitOrder(Perp, 1m, 100m, DateTime.UtcNow)));
            Assert.AreEqual("margin/order", probe.QueryEndpointFor(SecurityType.Crypto));
            Assert.AreEqual("um/order", probe.QueryEndpointFor(SecurityType.CryptoFuture));
            Assert.AreEqual("margin/myTrades", probe.TradesEndpointFor(SecurityType.Crypto));
            Assert.AreEqual("um/userTrades", probe.TradesEndpointFor(SecurityType.CryptoFuture));
            Assert.AreEqual(TimeSpan.FromHours(24), probe.WindowFor(SecurityType.Crypto));
            Assert.AreEqual(TimeSpan.FromDays(7), probe.WindowFor(SecurityType.CryptoFuture));
            Assert.AreEqual("https://api.binance.com/api/v3", probe.DataEndpointFor(SecurityType.Crypto));
            Assert.AreEqual("https://fapi.binance.com/fapi/v1", probe.DataEndpointFor(SecurityType.CryptoFuture));
            Assert.AreEqual("/papi/v1/listenKey", probe.ListenKeyEndpoint);
            Assert.IsTrue(probe.RequiresSymbol, "margin/myTrades needs a symbol; asking per symbol on both products is the safe shape");
        }

        [Test]
        public void UntypedCallsAreRefused_NotSilentlyRoutedToOneProduct()
        {
            var probe = new Probe();
            Assert.Throws<ArgumentException>(() => probe.QueryEndpointFor(null));
            Assert.Throws<ArgumentException>(() => probe.TradesEndpointFor(null));
            Assert.Throws<ArgumentException>(() => probe.DataEndpointFor(null));
            Assert.Throws<NotSupportedException>(() => probe.GetAccountInformation());
        }

        [Test]
        public void MarginOrderBodyAutoBorrowsAndRepays_UmBodyIsOneWay()
        {
            var probe = new Probe();
            var margin = probe.BodyFor(new LimitOrder(Spot, -0.01m, 60000m, DateTime.UtcNow));
            Assert.AreEqual("AUTO_BORROW_REPAY", margin["sideEffectType"]);
            Assert.AreEqual("RESULT", margin["newOrderRespType"]);
            Assert.AreEqual("SELL", margin["side"]);
            Assert.IsFalse(margin.ContainsKey("positionSide"));

            var um = probe.BodyFor(new MarketOrder(Perp, 0.01m, DateTime.UtcNow));
            Assert.AreEqual("BOTH", um["positionSide"]);
            Assert.IsFalse(um.ContainsKey("sideEffectType"));
        }

        /// <summary>UM has no LIMIT_MAKER: post-only on the perp is LIMIT + GTX. Spot keeps LIMIT_MAKER.</summary>
        [Test]
        public void PostOnlyIsGtxOnUm_LimitMakerOnSpot()
        {
            var probe = new Probe();
            var postOnly = new BinanceOrderProperties { PostOnly = true };

            var um = probe.BodyFor(new LimitOrder(Perp, 0.01m, 60000m, DateTime.UtcNow, properties: postOnly));
            Assert.AreEqual("LIMIT", um["type"]);
            Assert.AreEqual("GTX", um["timeInForce"]);

            var spot = probe.BodyFor(new LimitOrder(Spot, 0.01m, 60000m, DateTime.UtcNow, properties: postOnly));
            Assert.AreEqual("LIMIT_MAKER", spot["type"]);
            Assert.IsFalse(spot.ContainsKey("timeInForce"));

            var plain = probe.BodyFor(new LimitOrder(Perp, 0.01m, 60000m, DateTime.UtcNow));
            Assert.AreEqual("LIMIT", plain["type"]);
            Assert.AreEqual("GTC", plain["timeInForce"]);
        }

        [Test]
        public void ConditionalOrdersAreRefusedBeforeReachingTheWire()
        {
            var probe = new Probe();
            Assert.Throws<NotSupportedException>(() => probe.BodyFor(new StopMarketOrder(Perp, 1m, 50000m, DateTime.UtcNow)));
            Assert.Throws<NotSupportedException>(() => probe.BodyFor(new StopLimitOrder(Spot, 1m, 50000m, 49000m, DateTime.UtcNow)));
        }

        private class Probe : BinancePortfolioMarginRestApiClient
        {
            public Probe() : base(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null, "key", "secret",
                "https://papi.binance.com", "https://api.binance.com", "https://fapi.binance.com", null) { }
            public string Prefix => ApiPrefix;
            public string ListenKeyEndpoint => UserDataStreamEndpoint;
            public bool RequiresSymbol => AccountTradesRequireSymbol;
            public string EndpointFor(Order order) => ResolveOrderEndpoint(order);
            public string QueryEndpointFor(SecurityType? t) => OrderQueryEndpointFor(t);
            public string TradesEndpointFor(SecurityType? t) => AccountTradesEndpointFor(t);
            public TimeSpan WindowFor(SecurityType? t) => MaxAccountTradesWindowFor(t);
            public string DataEndpointFor(SecurityType? t) => GetBaseDataEndpoint(t);
            public IDictionary<string, object> BodyFor(Order order) => CreateOrderBody(order);
        }
    }
}
