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

using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance.Messages;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// Parsing of Binance's account trade list. The field this fixture is really about is the SIDE:
    /// spot sends <c>isBuyer</c>, futures sends <c>buyer</c> and <c>side</c>, and a fill whose
    /// direction is guessed wrong is a position recovered with the sign flipped.
    /// </summary>
    [TestFixture]
    public class BinanceAccountTradeTests
    {
        // Verbatim from the spot /api/v3/myTrades documentation.
        private const string SpotTrade = @"{
            ""symbol"": ""BNBBTC"",
            ""id"": 28457,
            ""orderId"": 100234,
            ""orderListId"": -1,
            ""price"": ""4.00000100"",
            ""qty"": ""12.00000000"",
            ""quoteQty"": ""48.000012"",
            ""commission"": ""10.10000000"",
            ""commissionAsset"": ""BNB"",
            ""time"": 1499865549590,
            ""isBuyer"": true,
            ""isMaker"": false,
            ""isBestMatch"": true
        }";

        // Verbatim from the USD-M futures /fapi/v1/userTrades documentation.
        private const string FuturesTrade = @"{
            ""buyer"": false,
            ""commission"": ""-0.07819010"",
            ""commissionAsset"": ""USDT"",
            ""id"": 698759,
            ""maker"": false,
            ""orderId"": 25851813,
            ""price"": ""7819.01"",
            ""qty"": ""0.002"",
            ""quoteQty"": ""15.63802"",
            ""realizedPnl"": ""-0.91539999"",
            ""side"": ""SELL"",
            ""positionSide"": ""SHORT"",
            ""symbol"": ""BTCUSDT"",
            ""time"": 1569514978020
        }";

        [Test]
        public void ParsesASpotFill()
        {
            var trade = JsonConvert.DeserializeObject<AccountTrade>(SpotTrade);

            Assert.AreEqual("BNBBTC", trade.Symbol);
            Assert.AreEqual(28457, trade.Id);
            Assert.AreEqual(100234, trade.OrderId);
            Assert.AreEqual(4.000001m, trade.Price);
            Assert.AreEqual(12m, trade.Quantity);
            Assert.AreEqual(10.1m, trade.Commission);
            Assert.AreEqual("BNB", trade.CommissionAsset);
            Assert.AreEqual(true, trade.IsBuyer);
        }

        [Test]
        public void ParsesAFuturesFill_WhoseSideFieldIsNamedDifferently()
        {
            var trade = JsonConvert.DeserializeObject<AccountTrade>(FuturesTrade);

            Assert.AreEqual("BTCUSDT", trade.Symbol);
            Assert.AreEqual(false, trade.IsBuyer, "futures sends 'buyer', not 'isBuyer'");
            Assert.AreEqual(-0.0781901m, trade.Commission, "futures reports the fee negative");
        }

        [Test]
        public void SideFallsBackToTheTextField()
        {
            var trade = JsonConvert.DeserializeObject<AccountTrade>(@"{""symbol"":""BTCUSDT"",""id"":1,""side"":""BUY""}");

            Assert.AreEqual(true, trade.IsBuyer);
        }

        [Test]
        public void AFillWithNoSideAtAllIsNullRatherThanASell()
        {
            // The one field a fill is useless without. Defaulting a missing side to false would
            // book a buy as a sell and flip the sign of a recovered position, silently.
            var trade = JsonConvert.DeserializeObject<AccountTrade>(@"{""symbol"":""BTCUSDT"",""id"":1}");

            Assert.IsNull(trade.IsBuyer);
        }

        [Test]
        public void TheExecutionIdIsQualifiedByTheSymbol()
        {
            // Binance's trade id is unique per symbol only, so the bare id would let two symbols'
            // trade 28457 dedupe against each other in the reconciliation replay.
            var trade = JsonConvert.DeserializeObject<AccountTrade>(SpotTrade);

            Assert.AreEqual("BNBBTC-28457", trade.ExecutionId);
        }

        [Test]
        public void TheTimeIsUnixMilliseconds()
        {
            var trade = JsonConvert.DeserializeObject<AccountTrade>(SpotTrade);

            Assert.AreEqual(new System.DateTime(2017, 7, 12, 13, 19, 9, 590), trade.TimeUtc);
        }
    }
}
