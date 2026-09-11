using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Messages;

namespace QuantConnect.Tests.Brokerages.Binance
{
    [TestFixture]
    public class BinancePortfolioMarginMessagesTests
    {
        [Test]
        public void BalanceAmountIsNetOfBorrowAndInterest()
        {
            const string json = "{\"asset\":\"USDT\",\"totalWalletBalance\":\"1000\",\"crossMarginAsset\":\"600\"," +
                "\"crossMarginBorrowed\":\"50\",\"crossMarginFree\":\"550\",\"crossMarginInterest\":\"0.5\"," +
                "\"crossMarginLocked\":\"0\",\"umWalletBalance\":\"400\",\"umUnrealizedPNL\":\"-3\",\"negativeBalance\":\"0\",\"updateTime\":1}";
            var row = JsonConvert.DeserializeObject<PortfolioMarginBalance>(json);
            Assert.AreEqual("USDT", row.Asset);
            Assert.AreEqual(949.5m, row.Amount);
            Assert.AreEqual(550m, row.Free);
            Assert.AreEqual(400m, row.UmWalletBalance);
        }

        [Test]
        public void AccountFieldsStayNullWhenAbsent()
        {
            var account = JsonConvert.DeserializeObject<PortfolioMarginAccount>("{\"uniMMR\":\"5.1\",\"accountEquity\":\"1000\"}");
            Assert.AreEqual(5.1m, account.UniMmr);
            Assert.IsNull(account.TotalAvailableBalance);
            Assert.IsNull(account.ActualEquity);
        }

        [Test]
        public void PositionAmountKeepsItsSign()
        {
            var row = JsonConvert.DeserializeObject<UmPositionRisk>("{\"symbol\":\"BTCUSDT\",\"positionAmt\":\"-0.002\",\"entryPrice\":\"60000\",\"positionSide\":\"BOTH\"}");
            Assert.AreEqual(-0.002m, row.PositionAmt);
        }
    }
}
