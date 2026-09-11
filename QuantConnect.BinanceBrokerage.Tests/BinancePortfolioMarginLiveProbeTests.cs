using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Configuration;
using QuantConnect.Util;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>Real account, read-only. Needs binance-api-key/secret for a Portfolio Margin account in the test config.</summary>
    [TestFixture, Explicit("Real Portfolio Margin account; read-only but needs credentials")]
    public class BinancePortfolioMarginLiveProbeTests
    {
        private BinancePortfolioMarginRestApiClient _client;

        [SetUp]
        public void SetUp()
        {
            _client = new BinancePortfolioMarginRestApiClient(new SymbolPropertiesDatabaseSymbolMapper(Market.Binance), null,
                Config.Get("binance-api-key"), Config.Get("binance-api-secret"),
                "https://papi.binance.com", "https://api.binance.com", "https://fapi.binance.com",
                new RateGate(10, System.TimeSpan.FromSeconds(1)));
        }

        [Test]
        public void AccountAnswersWithTheFieldsTheMarginWriteNeeds()
        {
            var account = _client.GetPortfolioMarginAccount();
            Assert.IsNotNull(account.TotalAvailableBalance, "totalAvailableBalance absent - the margin write would never happen");
            Assert.IsNotNull(account.ActualEquity);
            TestContext.WriteLine($"uniMMR={account.UniMmr} equity={account.ActualEquity} available={account.TotalAvailableBalance}");
        }

        [Test]
        public void PositionModeIsOneWay()
        {
            Assert.IsFalse(_client.IsDualSidePosition(), "hedge mode would reject every positionSide=BOTH order; switch the account to one-way first");
        }

        [Test]
        public void ListenKeyIsIssued()
        {
            var key = _client.CreateListenKey();
            Assert.IsNotEmpty(key);
            _client.StopSession();
        }

        [Test]
        public void BothExchangeInfosLoad()
        {
            Assert.Greater(_client.GetSpotExchangeInfo().Symbols.Length, 0);
            Assert.Greater(_client.GetFuturesExchangeInfo().Symbols.Length, 0);
        }
    }
}
