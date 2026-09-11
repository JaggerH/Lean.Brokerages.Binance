using Newtonsoft.Json;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>One row of <c>GET /papi/v1/um/positionRisk</c>. <c>positionAmt</c> is signed.</summary>
    public class UmPositionRisk
    {
        [JsonProperty("symbol")] public string Symbol { get; set; }
        [JsonProperty("positionAmt")] public decimal PositionAmt { get; set; }
        [JsonProperty("entryPrice")] public decimal EntryPrice { get; set; }
        [JsonProperty("markPrice")] public decimal MarkPrice { get; set; }
        [JsonProperty("unRealizedProfit")] public decimal UnrealizedProfit { get; set; }
        [JsonProperty("positionSide")] public string PositionSide { get; set; }
        [JsonProperty("updateTime")] public long UpdateTime { get; set; }
    }
}
