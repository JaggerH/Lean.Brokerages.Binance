using Newtonsoft.Json;

namespace QuantConnect.Brokerages.Binance.Messages
{
    /// <summary>
    /// One row of <c>GET /papi/v1/balance</c>. Two wallets per asset (cross margin and UM) under one
    /// risk number; <see cref="Amount"/> is the NET the engine's cash book wants: everything held
    /// minus what is borrowed and owed, the same sign convention as <see cref="MarginBalance.NetAsset"/>.
    /// <see cref="BalanceEntry.Free"/> / <see cref="BalanceEntry.Locked"/> are filled from the cross
    /// margin wallet so the base class's readers keep working.
    /// </summary>
    public class PortfolioMarginBalance : BalanceEntry
    {
        [JsonProperty("totalWalletBalance")] public decimal TotalWalletBalance { get; set; }
        [JsonProperty("crossMarginAsset")] public decimal CrossMarginAsset { get; set; }
        [JsonProperty("crossMarginBorrowed")] public decimal CrossMarginBorrowed { get; set; }
        [JsonProperty("crossMarginFree")] public decimal CrossMarginFree { get => Free; set => Free = value; }
        [JsonProperty("crossMarginInterest")] public decimal CrossMarginInterest { get; set; }
        [JsonProperty("crossMarginLocked")] public decimal CrossMarginLocked { get => Locked; set => Locked = value; }
        [JsonProperty("umWalletBalance")] public decimal UmWalletBalance { get; set; }
        [JsonProperty("umUnrealizedPNL")] public decimal UmUnrealizedPnl { get; set; }
        [JsonProperty("negativeBalance")] public decimal NegativeBalance { get; set; }
        [JsonProperty("updateTime")] public long UpdateTime { get; set; }

        public override decimal Amount => TotalWalletBalance - CrossMarginBorrowed - CrossMarginInterest;
    }
}
