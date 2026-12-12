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
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Interfaces;
using QuantConnect.Packets;
using QuantConnect.Securities;
using QuantConnect.Util;

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>Factory for <see cref="BinancePortfolioMarginBrokerage"/>.</summary>
    public class BinancePortfolioMarginBrokerageFactory : BrokerageFactory
    {
        public const string PmApiUrlKey = "binance-pm-api-url";
        public const string PmWsUrlKey = "binance-pm-websocket-url";
        public const string SpotApiUrlKey = "binance-spot-api-url";
        public const string SpotWsUrlKey = "binance-spot-websocket-url";
        public const string FuturesApiUrlKey = "binance-futures-api-url";
        public const string FuturesWsUrlKey = "binance-futures-websocket-url";

        public BinancePortfolioMarginBrokerageFactory() : base(typeof(BinancePortfolioMarginBrokerage))
        {
        }

        public override void Dispose()
        {
        }

        /// <summary>
        /// papi has no testnet: every default is a production host. The spot / futures entries are
        /// public-data hosts only (exchangeInfo, tickers, klines, market streams); trading and the
        /// user stream go to papi.
        /// </summary>
        public override Dictionary<string, string> BrokerageData => new Dictionary<string, string>
        {
            { "binance-api-key", Config.Get("binance-api-key") },
            { "binance-api-secret", Config.Get("binance-api-secret") },
            { PmApiUrlKey, Config.Get(PmApiUrlKey, "https://papi.binance.com") },
            { PmWsUrlKey, Config.Get(PmWsUrlKey, "wss://fstream.binance.com/pm/ws") },
            { SpotApiUrlKey, Config.Get(SpotApiUrlKey, "https://api.binance.com") },
            { SpotWsUrlKey, Config.Get(SpotWsUrlKey, "wss://stream.binance.com:9443/ws") },
            { FuturesApiUrlKey, Config.Get(FuturesApiUrlKey, "https://fapi.binance.com") },
            { FuturesWsUrlKey, Config.Get(FuturesWsUrlKey, "wss://fstream.binance.com/ws") },
        };

        public override IBrokerageModel GetBrokerageModel(IOrderProvider orderProvider) =>
            new BinancePortfolioMarginBrokerageModel(AccountType.Margin);

        public override IBrokerage CreateBrokerage(LiveNodePacket job, IAlgorithm algorithm)
        {
            var errors = new List<string>();
            var apiKey = Read<string>(job.BrokerageData, "binance-api-key", errors);
            var apiSecret = Read<string>(job.BrokerageData, "binance-api-secret", errors);
            var papiUrl = Read<string>(job.BrokerageData, PmApiUrlKey, errors);
            var pmWsUrl = Read<string>(job.BrokerageData, PmWsUrlKey, errors);
            var spotApiUrl = Read<string>(job.BrokerageData, SpotApiUrlKey, errors);
            var spotWsUrl = Read<string>(job.BrokerageData, SpotWsUrlKey, errors);
            var futuresApiUrl = Read<string>(job.BrokerageData, FuturesApiUrlKey, errors);
            var futuresWsUrl = Read<string>(job.BrokerageData, FuturesWsUrlKey, errors);
            if (errors.Count != 0)
            {
                throw new ArgumentException(string.Join(Environment.NewLine, errors));
            }

            var brokerage = new BinancePortfolioMarginBrokerage(apiKey, apiSecret, papiUrl, pmWsUrl,
                spotApiUrl, spotWsUrl, futuresApiUrl, futuresWsUrl, algorithm,
                Composer.Instance.GetExportedValueByTypeName<IDataAggregator>(Config.Get("data-aggregator", "QuantConnect.Lean.Engine.DataFeeds.AggregationManager"), forceTypeNameOnExisting: false),
                job);
            Composer.Instance.AddPart<IDataQueueHandler>(brokerage);
            Composer.Instance.AddPart<IFundingRateHistoryProvider>(brokerage);
            return brokerage;
        }
    }
}
