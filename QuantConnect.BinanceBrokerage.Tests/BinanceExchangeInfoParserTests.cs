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

using System.Linq;
using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Brokerages.Binance;
using QuantConnect.Brokerages.Binance.Messages;

namespace QuantConnect.Tests.Brokerages.Binance
{
    /// <summary>
    /// The parser is shared by the Connect()-time sync and the ToolBox; these pin the venue's
    /// column conventions so neither consumer can drift (see BinanceExchangeInfoParser remarks).
    /// Fixtures are trimmed copies of real 2026-08-28 exchangeInfo payloads.
    /// </summary>
    [TestFixture]
    public class BinanceExchangeInfoParserTests
    {
        private const string UsdM = @"{""symbols"":[
          {""symbol"":""ALLUSDT"",""contractType"":""PERPETUAL"",""quoteAsset"":""USDT"",""contractSize"":0,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.000100""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""1"",""minQty"":""10""},
                        {""filterType"":""MIN_NOTIONAL"",""notional"":""5""}]},
          {""symbol"":""BTCUSDT_260925"",""contractType"":""CURRENT_QUARTER"",""quoteAsset"":""USDT"",""contractSize"":0,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.1""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""0.001"",""minQty"":""0.001""},
                        {""filterType"":""MIN_NOTIONAL"",""notional"":""50""}]},
          {""symbol"":""TSLAUSDT"",""contractType"":""TRADIFI_PERPETUAL"",""quoteAsset"":""USDT"",""contractSize"":0,
           ""underlyingType"":""EQUITY"",""underlyingSubType"":[""TradFi""],
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.00001""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""0.01"",""minQty"":""0.01""},
                        {""filterType"":""MIN_NOTIONAL"",""notional"":""5""}]}]}";

        private const string CoinM = @"{""symbols"":[
          {""symbol"":""BTCUSD_PERP"",""contractType"":""PERPETUAL"",""quoteAsset"":""USD"",""contractSize"":100,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.1""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""1"",""minQty"":""1""}]}]}";

        private const string Spot = @"{""symbols"":[
          {""symbol"":""BTCUSDT"",""quoteAsset"":""USDT"",""isSpotTradingAllowed"":true,
           ""filters"":[{""filterType"":""PRICE_FILTER"",""tickSize"":""0.01000000""},
                        {""filterType"":""LOT_SIZE"",""stepSize"":""0.00001000"",""minQty"":""0.00001000""},
                        {""filterType"":""NOTIONAL"",""minNotional"":""5.00000000""}]},
          {""symbol"":""ONLYDERIV"",""quoteAsset"":""USDT"",""isSpotTradingAllowed"":false,""isMarginTradingAllowed"":false,
           ""filters"":[]}]}";

        [Test]
        public void UsdM_ReadsBothFloors_AndSkipsDatedContracts()
        {
            var rows = BinanceExchangeInfoParser.ParseFutures(Market.Binance, JsonConvert.DeserializeObject<ExchangeInfo>(UsdM)).ToList();

            Assert.AreEqual(2, rows.Count, "dated deliverables are not perpetuals; crypto and TradFi perpetuals both are");
            var (key, props) = (rows[0].Key, rows[0].Value);
            Assert.AreEqual("binance", key.Market);
            Assert.AreEqual("ALLUSDT", key.Symbol);
            Assert.AreEqual(SecurityType.CryptoFuture, key.SecurityType);
            Assert.AreEqual(1m, props.ContractMultiplier);
            Assert.AreEqual(0.0001m, props.MinimumPriceVariation);
            Assert.AreEqual(1m, props.LotSize);
            Assert.AreEqual(5m, props.MinimumOrderSize, "futures name the notional field 'notional'");
            Assert.AreEqual(10m, props.MinimumOrderQuantity, "minQty is NOT stepSize on this symbol");
        }

        [Test]
        public void UsdM_TradFiPerpetual_IsAPerpetualToo()
        {
            // 股票永续的 contractType 是 TRADIFI_PERPETUAL，不是 PERPETUAL。只认后者会把 TSLAUSDT 这类合约
            // 静默扔掉：合约属性同步不进内存，tradfi 那条腿下单没有尺寸依据。
            var rows = BinanceExchangeInfoParser.ParseFutures(Market.Binance, JsonConvert.DeserializeObject<ExchangeInfo>(UsdM)).ToList();

            var tsla = rows.Single(r => r.Key.Symbol == "TSLAUSDT");
            Assert.AreEqual(SecurityType.CryptoFuture, tsla.Key.SecurityType);
            Assert.AreEqual(0.00001m, tsla.Value.MinimumPriceVariation);
            Assert.AreEqual(0.01m, tsla.Value.LotSize);
            Assert.AreEqual(0.01m, tsla.Value.MinimumOrderQuantity);
            Assert.AreEqual(5m, tsla.Value.MinimumOrderSize);
        }

        [Test]
        public void CoinM_HasMultiplierAndQuantityFloor_ButNoNotional()
        {
            var row = BinanceExchangeInfoParser.ParseFutures(Market.Binance, JsonConvert.DeserializeObject<ExchangeInfo>(CoinM)).Single();

            Assert.AreEqual("BTCUSD", row.Key.Symbol, "_PERP suffix dropped for the Lean symbol");
            Assert.AreEqual("BTCUSD_PERP", row.Value.MarketTicker);
            Assert.AreEqual(100m, row.Value.ContractMultiplier);
            Assert.IsNull(row.Value.MinimumOrderSize, "COIN-M publishes no MIN_NOTIONAL filter");
            Assert.AreEqual(1m, row.Value.MinimumOrderQuantity);
        }

        [Test]
        public void Spot_ReadsMinNotional_NormalizesTrailingZeros_AndSkipsNonSpot()
        {
            var rows = BinanceExchangeInfoParser.ParseSpot(Market.Binance, JsonConvert.DeserializeObject<ExchangeInfo>(Spot)).ToList();

            Assert.AreEqual(1, rows.Count);
            var props = rows[0].Value;
            Assert.AreEqual(SecurityType.Crypto, rows[0].Key.SecurityType);
            Assert.AreEqual(5m, props.MinimumOrderSize, "spot names the notional field 'minNotional'");
            Assert.AreEqual("0.01", props.MinimumPriceVariation.ToString());
            Assert.AreEqual("0.00001", props.LotSize.ToString(), "csv rows must not carry the API's trailing zeros");
            Assert.AreEqual(0.00001m, props.MinimumOrderQuantity);
        }
    }
}
