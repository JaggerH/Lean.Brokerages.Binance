using Newtonsoft.Json;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// <c>GET /papi/v1/account</c>. Every figure is in USD. Fields are nullable on purpose: the
    /// margin write must be able to tell "the venue reported 0" from "the venue did not report".
    /// </summary>
    public class PortfolioMarginAccount
    {
        [JsonProperty("uniMMR")] public decimal? UniMmr { get; set; }
        [JsonProperty("accountEquity")] public decimal? AccountEquity { get; set; }
        [JsonProperty("actualEquity")] public decimal? ActualEquity { get; set; }
        [JsonProperty("accountInitialMargin")] public decimal? AccountInitialMargin { get; set; }
        [JsonProperty("accountMaintMargin")] public decimal? AccountMaintMargin { get; set; }
        [JsonProperty("accountStatus")] public string AccountStatus { get; set; }
        [JsonProperty("totalAvailableBalance")] public decimal? TotalAvailableBalance { get; set; }
        [JsonProperty("totalMarginOpenLoss")] public decimal? TotalMarginOpenLoss { get; set; }
        [JsonProperty("updateTime")] public long UpdateTime { get; set; }
    }
}
