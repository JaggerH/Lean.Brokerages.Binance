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
using Newtonsoft.Json.Linq;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Orders.Ledger;
using QuantConnect.Packets;
using QuantConnect.Securities;
using QuantConnect.Securities.UnifiedMargin;
using QuantConnect.Util;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using QuantConnect.Api;
using RestSharp;
using Timer = System.Timers.Timer;
using QuantConnect.Brokerages.Binance.Constants;
using QuantConnect.Brokerages.Binance.Enums;
using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("QuantConnect.Brokerages.Binance.Tests")]

namespace QuantConnect.Brokerages.Binance
{
    /// <summary>
    /// Binance brokerage implementation
    /// </summary>
    [BrokerageFactory(typeof(BinanceBrokerageFactory))]
    public partial class BinanceBrokerage : BaseWebsocketsBrokerage, IDataQueueHandler, IClientOrderIdQuery, IPrivateOrderStreamStatus
    {
        /// <summary>
        /// Spot <c>newClientOrderId</c>: max 36 chars. Charset out of measured error text, not
        /// docs — Binance's spot API reference does not spell it out; a too-wide key is rejected,
        /// not truncated, and the rejection message is the pattern below verbatim.
        /// </summary>
        private static readonly QuantConnect.Orders.Ledger.OrderKeyConstraint SpotKeyConstraint =
            new QuantConnect.Orders.Ledger.OrderKeyConstraint(36, "^[a-zA-Z0-9_-]+$");

        /// <summary>
        /// USD-M futures <c>newClientOrderId</c>: max 36 chars, wider charset than spot (adds
        /// <c>. : /</c>). Source: docs/api/futures/usdm-rest-api.yaml, <c>newClientOrderId</c>
        /// x-description-cn. Applied to Coin-M futures too — docs/api/futures/coinm-rest-api.yaml:6704
        /// and :7607 give Coin-M's own <c>newClientOrderId</c> the identical pattern
        /// <c>^[\.A-Z\:/a-z0-9_-]{1,36}$</c>, so this is not a guess.
        /// </summary>
        private static readonly QuantConnect.Orders.Ledger.OrderKeyConstraint FuturesKeyConstraint =
            new QuantConnect.Orders.Ledger.OrderKeyConstraint(36, "^[\\.A-Z:/a-z0-9_-]+$");

        /// <summary>
        /// No-ledger warning is logged once per run, not once per order — it is a static fact
        /// about how this run was wired (algorithm is not an AIAlgorithm), not a per-order event.
        /// Logging it on every order would bury real errors under repeat noise on a busy strategy.
        /// </summary>
        private bool _ledgerWarningLogged;

        /// <summary>
        /// Same one-time-per-run treatment as <see cref="_ledgerWarningLogged"/>, for the other
        /// reason <see cref="BuildClientOrderId"/> can return null: an order type this REST client
        /// does not support a client key for (Futures algo/conditional orders — see
        /// <see cref="BinanceBaseRestApiClient.SupportsClientOrderId"/>). Without this warning that
        /// gap is silent: the order is placed with no ledger key at all, and a crash mid-flight
        /// leaves no Intent for <c>OrderLedgerRecovery</c> to find.
        /// </summary>
        private bool _algoOrderLedgerWarningLogged;

        /// <summary>
        /// Cached because the getter on <see cref="AIAlgorithm"/> is not free to hit repeatedly
        /// (lazily opens the ledger file, an exclusive OS lock) and <see cref="BuildClientOrderId"/>
        /// runs on every order placement.
        /// </summary>
        private QuantConnect.Interfaces.IOrderLedger _ledger;
        private bool _ledgerResolved;

        /// <summary>
        /// This run's order ledger, or null when <see cref="_algorithm"/> is not an
        /// <see cref="AIAlgorithm"/> (e.g. the Python wrapper for a plain algorithm) — the ledger
        /// is opt-in infrastructure, not every algorithm gets one.
        /// </summary>
        private QuantConnect.Interfaces.IOrderLedger Ledger
        {
            get
            {
                // _algorithm != null guards the latch itself: touching this getter once before
                // _algorithm is assigned would permanently pin _ledgerResolved to true and the
                // ledger would silently never wire up for the rest of the run.
                if (!_ledgerResolved && _algorithm != null)
                {
                    _ledger = (_algorithm as QuantConnect.Interfaces.AIAlgorithm)?.OrderLedger;
                    _ledgerResolved = true;
                }
                return _ledger;
            }
        }

        private IAlgorithm _algorithm;

        /// <summary>
        /// True when this instance was built to carry market data only and will never place an
        /// order: no algorithm was injected.
        /// </summary>
        /// <remarks>
        /// A live run legitimately holds TWO instances of this brokerage, and that is the official
        /// model rather than a misconfiguration. <c>live-mode-brokerage: CompositeBrokerage</c>
        /// trades through the inner instance built by <c>BinanceBrokerageFactory.CreateBrokerage</c>,
        /// which is handed the algorithm; <c>data-queue-handler: ['BinanceBrokerage', …]</c> makes
        /// the engine build a second one through <see cref="SetJob"/>, whose <see cref="SetJobInit"/>
        /// passes <c>algorithm: null</c> because there is nothing for it to trade with. "Was an
        /// algorithm injected" is not a heuristic - it is the one difference between the two paths,
        /// and <see cref="Initialize"/> already keys the user data stream off it (only an instance
        /// with an algorithm ever allocates a listen key), which is why this brokerage has not been
        /// heard raising false alarms. This makes that contract explicit and enforced at the entry
        /// point rather than implied by where the stream happens to be connected.
        ///
        /// WHY NOT <c>Ledger == null</c>. That is true of two states that need OPPOSITE responses:
        /// this one (nothing to record, so silence is correct) and a real trading instance whose
        /// ledger failed to wire up (the loudest thing this system can say). The "no OrderLedger
        /// wired" error in <see cref="BuildClientOrderId"/> stays exactly as it is - only an
        /// instance that places orders ever reaches it.
        /// </remarks>
        private bool IsDataQueueHandlerOnly => _algorithm == null;

        private SymbolPropertiesDatabaseSymbolMapper _symbolMapper;

        // Binance allows 5 messages per second, but we still get rate limited if we send a lot of messages at that rate
        // By sending 3 messages per second, evenly spaced out, we can keep sending messages without being limited
        private readonly RateGate _webSocketRateLimiter = new RateGate(1, TimeSpan.FromMilliseconds(330));
        private RateGate _webApiRateLimiter;
        private long _lastRequestId;

        private LiveNodePacket _job;
        private string _webSocketBaseUrl;
        private Timer _keepAliveTimer;

        /// <summary>
        /// Drives the account sweep, which doubles as the venue's short-cycle liveness probe. The
        /// user stream pushes only on events and the listen-key keep-alive fires every 30 minutes
        /// (23.5 hours for cross margin), so without this a dead private connection can go unnoticed
        /// for up to two days. Same shape as Gate's 60s account poll: a signed REST read that the
        /// venue must answer, whose reply is written into the data plane and stamped on success.
        /// </summary>
        private Timer _accountPollTimer;
        private const string AccountPollChannel = "account-poll";
        private const string PositionsSnapshotChannel = "positions-snapshot";
        private const double AccountPollIntervalMs = 60 * 1000;

        private readonly object _sweepLock = new();
        private bool _sweepInProgress;

        /// <summary>
        /// What the previous successful sweep reported. The REST replies carry only non-zero
        /// entries, so an entry that disappears means "closed", not "unchanged" — without this the
        /// data plane would keep serving the last non-zero number for a position that is now flat.
        /// Ordinal, to match the data plane's own currency key: a case-insensitive set here would
        /// treat "usdt" and "USDT" as the same entry while the plane files them separately, and the
        /// one that never got zeroed would sit there stale.
        /// </summary>
        private HashSet<string> _lastSweptCurrencies = new(StringComparer.Ordinal);
        private HashSet<Symbol> _lastSweptPositions = new();

        /// <summary>
        /// One full account sweep: balances and positions are both written into the data plane, and
        /// only then are <c>positions-snapshot</c> and <c>account-poll</c> stamped.
        /// </summary>
        /// <remarks>
        /// If either query fails, nothing is written at all — not even the zero-outs — and neither
        /// channel is stamped. Half a reply must never overwrite a whole one: zeroing on a failed
        /// query would turn "the REST path is down" into "the venue says the position is flat", and
        /// stamping on a partial write would have the adjudicator vouch for numbers nobody read.
        /// A missing stamp is the loud outcome: the adjudicator reads it as "没验到".
        ///
        /// A malformed entry that throws part-way through the writes cannot un-write what already
        /// landed: those numbers stay in the data plane. What is guaranteed instead is that nothing
        /// vouches for them and nothing loses track of them — no stamp is placed, and every entry
        /// this attempt did write is folded into <c>_lastSwept*</c> alongside what the last complete
        /// sweep reported. That union is the whole point: an entry written only by a failed attempt
        /// is not in the previous list, so without it the next clean sweep would not know to zero it,
        /// yet that sweep's stamp says "everything I did not report is flat" — leaving a stale
        /// number the reconciler would read as a live position.
        ///
        /// The timer thread and the engine's setup thread can both arrive here; a sweep already in
        /// flight makes the second caller return rather than queue, since a queued sweep would only
        /// re-read the same account a moment later.
        /// </remarks>
        /// <returns>
        /// The holdings this sweep read, so <see cref="GetAccountHoldings"/> can answer from them
        /// instead of asking the venue a second time — for the futures clients both reads come off
        /// the same <c>/account</c> endpoint, and two reads a moment apart can disagree, which would
        /// leave the engine seeded from one list while the data plane holds the other.
        /// <c>null</c> when this call was skipped or failed, meaning the caller has to ask itself.
        /// </returns>
        internal List<Holding> SweepAccount(Func<Messages.BalanceEntry[]> balances, Func<List<Holding>> holdings, Action margin = null)
        {
            lock (_sweepLock)
            {
                if (_sweepInProgress)
                {
                    Log.Trace($"BinanceBrokerage.SweepAccount(): {MarketName} sweep already in progress, skipping this one");
                    return null;
                }
                _sweepInProgress = true;
            }

            try
            {
                Messages.BalanceEntry[] entries;
                List<Holding> positions;

                try
                {
                    entries = balances() ?? throw new InvalidOperationException("null balance reply");
                }
                catch (Exception exception)
                {
                    Log.Error($"BinanceBrokerage.SweepAccount(): {MarketName} balance query failed, " +
                        $"{PositionsSnapshotChannel}/{AccountPollChannel} not stamped: {exception.Message}");
                    return null;
                }

                try
                {
                    positions = holdings() ?? throw new InvalidOperationException("null holdings reply");
                }
                catch (Exception exception)
                {
                    Log.Error($"BinanceBrokerage.SweepAccount(): {MarketName} holdings query failed, " +
                        $"{PositionsSnapshotChannel}/{AccountPollChannel} not stamped: {exception.Message}");
                    return null;
                }

                // Declared outside the try so a throw part-way through still hands back what was
                // written: those entries have to be remembered, or nothing will ever zero them.
                var seenCurrencies = new HashSet<string>(StringComparer.Ordinal);
                var seenPositions = new HashSet<Symbol>();

                try
                {
                    var now = DateTime.UtcNow;
                    var plane = BrokerageDataService.Instance;

                    foreach (var entry in entries)
                    {
                        plane.UpdateCurrencyBalance(MarketName, entry.Asset, ToCurrencyBalance(entry, now));
                        seenCurrencies.Add(entry.Asset);
                    }

                    foreach (var holding in positions)
                    {
                        plane.UpdateSecurityPosition(holding.Symbol, new BrokerageDataService.SecurityPositionData
                        {
                            Quantity = holding.Quantity,
                            AveragePrice = holding.AveragePrice,
                            ChangeReason = BrokerageDataService.PositionChangeReason.Snapshot,
                            VenueTimeUtc = now
                        });
                        seenPositions.Add(holding.Symbol);
                    }

                    foreach (var gone in _lastSweptCurrencies)
                    {
                        if (seenCurrencies.Contains(gone))
                        {
                            continue;
                        }
                        plane.UpdateCurrencyBalance(MarketName, gone, new BrokerageDataService.CurrencyBalance { UpdatedAt = now });
                    }

                    foreach (var gone in _lastSweptPositions)
                    {
                        if (seenPositions.Contains(gone))
                        {
                            continue;
                        }
                        plane.UpdateSecurityPosition(gone, new BrokerageDataService.SecurityPositionData
                        {
                            ChangeReason = BrokerageDataService.PositionChangeReason.Snapshot,
                            VenueTimeUtc = now
                        });
                    }

                    _lastSweptCurrencies = seenCurrencies;
                    _lastSweptPositions = seenPositions;

                    plane.RecordChannelHeartbeat(MarketName, PositionsSnapshotChannel);
                    plane.RecordChannelHeartbeat(MarketName, AccountPollChannel);

                    // Deliberately AFTER the stamps and inside its own catch: the margin write is the
                    // only part of the sweep that needs extra requests (one per borrowable asset), so
                    // letting it fail the sweep would trade a nice-to-have number for the liveness
                    // stamps that vouch for balances and positions already written above.
                    try
                    {
                        margin?.Invoke();
                    }
                    catch (Exception exception)
                    {
                        Log.Error($"BinanceBrokerage.SweepAccount(): {MarketName} margin write failed, " +
                            $"margin slot left as it was: {exception.Message}");
                    }

                    return positions;
                }
                catch (Exception exception)
                {
                    // Union, not replace: what this attempt wrote before it threw is now in the data
                    // plane and would otherwise be tracked by nobody, while what the last complete
                    // sweep reported is still owed a zero-out too. The next clean sweep zeroes
                    // whatever it does not see out of both.
                    _lastSweptCurrencies.UnionWith(seenCurrencies);
                    _lastSweptPositions.UnionWith(seenPositions);

                    Log.Error($"BinanceBrokerage.SweepAccount(): {MarketName} conversion/write failed, " +
                        $"{PositionsSnapshotChannel}/{AccountPollChannel} not stamped: {exception.Message}");

                    return null;
                }
            }
            finally
            {
                lock (_sweepLock)
                {
                    _sweepInProgress = false;
                }
            }
        }

        /// <summary>
        /// Each balance subtype keeps its equity in a different field, so it is read per subtype
        /// rather than computed: a cross-margin entry's <c>Free + Locked</c> is gross coins held,
        /// while the strategy's book carries the net — a borrowed-short leg would read as a long one.
        /// <c>AccruedInterest</c> / <c>MaxLoan</c> stay at their defaults; Binance's account
        /// endpoints do not carry them.
        /// </summary>
        private BrokerageDataService.CurrencyBalance ToCurrencyBalance(Messages.BalanceEntry entry, DateTime now) => entry switch
        {
            Messages.PortfolioMarginBalance pm => new BrokerageDataService.CurrencyBalance
            {
                AvailableBalance = pm.CrossMarginFree,
                FrozenBalance = pm.CrossMarginLocked,
                // Both wallets, NET: Amount is totalWalletBalance less the cross-margin borrow and
                // interest, plus the UM wallet's open PnL. A borrowed short spot leg reads negative
                // here, the same sign the cross-margin branch gets from NetAsset.
                Equity = pm.Amount + pm.UmUnrealizedPnl,
                Borrowed = pm.CrossMarginBorrowed,
                UpdatedAt = now
            },
            Messages.MarginBalance margin => new BrokerageDataService.CurrencyBalance
            {
                AvailableBalance = margin.Free,
                FrozenBalance = margin.Locked,
                Equity = margin.NetAsset,
                Borrowed = margin.Borrowed,
                UpdatedAt = now
            },
            Messages.FutureBalance future => new BrokerageDataService.CurrencyBalance
            {
                AvailableBalance = future.AvailableBalance,
                // 交易所不报冻结额,不编数: /fapi/v2/account 的 assets 条目没有 free/locked 这对字段,
                // 所以 FrozenBalance 留默认零。用 WalletBalance - AvailableBalance 去凑会把未实现盈亏
                // 和逐仓占用一起算成"冻结",那是编出来的数。
                Equity = future.WalletBalance,
                UpdatedAt = now
            },
            _ => new BrokerageDataService.CurrencyBalance
            {
                AvailableBalance = entry.Free,
                FrozenBalance = entry.Locked,
                Equity = entry.Free + entry.Locked,
                UpdatedAt = now
            }
        };

        /// <summary>
        /// Standing conditions of the margin write that are logged once per run rather than once per
        /// 60s sweep: an asset nothing can price, the account-wide asset set, and borrowing being
        /// switched off. Guarded by <see cref="_marginLogLock"/> — the setup thread and the timer
        /// thread both reach them.
        /// </summary>
        private readonly HashSet<string> _unpricedAssetsLogged = new(StringComparer.Ordinal);
        private string _loggedNeededAssets;
        private bool _borrowDisabledLogged;
        private readonly object _marginLogLock = new();

        /// <summary>
        /// Writes this cross-margin account's buying power into the data plane's margin slot, in the
        /// account's quote currency.
        /// </summary>
        /// <remarks>
        /// <para>
        /// <c>AvailableMargin</c> is the MINIMUM spendable capacity across the quote currency and every
        /// base currency this strategy trades here, each priced in the quote currency. A short leg
        /// borrows the base coin, whose lending pool can be far smaller than the quote side's;
        /// reporting the larger number gets the short order rejected after the long leg is already on.
        /// </para>
        /// <para>
        /// Per asset, capacity is <c>(Free + maxBorrowable.amount) * price</c>: <c>maxBorrowable</c> is
        /// ADDITIONAL borrowing headroom, so leaving out the free balance would report an account that
        /// owns 8000 USDT outright as able to spend only what it can borrow on top. With
        /// <c>borrowEnabled == false</c> the headroom term is dropped and own funds still count.
        /// </para>
        /// <para>
        /// Binance reports no per-account margin RATES, so <c>MaintenanceMarginRate</c> carries
        /// <c>marginLevel</c> and <c>InitialMarginRate</c> carries <c>collateralMarginLevel</c>: both
        /// are LEVEL RATIOS (asset value / liability, falling toward the 1.1 liquidation line), not
        /// percentages like Gate's and OKX's. A reader comparing them against a rate threshold will
        /// get the wrong answer for this venue. <c>InitialMarginUsed</c> / <c>MaintenanceMarginUsed</c>
        /// stay at their defaults — Binance does not report them and they are not invented here.
        /// </para>
        /// <para>
        /// Nothing at all is written when a TRADED asset (the quote currency or a subscribed pair's
        /// base) cannot be priced, or when any <c>maxBorrowable</c> reply is missing: a capacity short
        /// by one traded leg is indistinguishable from a real one to the reader, whereas a stale slot
        /// is visibly stale and makes the composite layer fall back to its own conservative estimate.
        /// A held asset OUTSIDE that set which cannot be priced — a delisted token, airdrop dust, an
        /// LD*/BETH-style row with no market against the quote currency — is instead EXCLUDED from
        /// equity and liability: understating equity is the conservative direction, while blocking the
        /// slot on dust would silently kill every margin write for the rest of the run. Each such asset
        /// is named once per run by the price chain, so the exclusion is visible.
        /// </para>
        /// </remarks>
        /// <param name="account">The cross-margin <c>/account</c> reply this sweep read.</param>
        /// <param name="maxBorrowable">Borrowable amount per asset; null means the venue did not answer.</param>
        /// <param name="priceInQuote">Price of an asset in the quote currency (quote itself is 1); 0 means unknown.</param>
        /// <param name="quote">The account's quote currency, i.e. the currency this slot is denominated in.</param>
        internal void WriteCrossMarginMargin(
            Messages.AccountInformation account,
            Func<string, Messages.MaxBorrowable> maxBorrowable,
            Func<string, decimal> priceInQuote,
            string quote)
        {
            if (account?.Balances == null || string.IsNullOrEmpty(quote))
            {
                Log.Trace($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} no account reply or no quote currency, margin not written");
                return;
            }

            // The quote currency is always in the set: the long leg spends it, and it is the one asset
            // that is needed even before any pair is subscribed.
            var needed = new HashSet<string>(StringComparer.Ordinal) { quote };
            foreach (var security in VenueCryptoSecurities())
            {
                needed.Add(security.BaseCurrency.Symbol);
            }
            LogNeededAssetsOnce(needed, quote);

            if (!account.BorrowEnabled && !_borrowDisabledLogged)
            {
                // Once, not every 60s: this is a standing property of the account, and repeating it
                // every minute buries the errors that are actual events.
                Log.Trace($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} borrowing is disabled on this account, " +
                    "available margin counts own free balances only");
                _borrowDisabledLogged = true;
            }
            _borrowDisabledLogged &= !account.BorrowEnabled;

            // Free per asset off the SAME payload the balances came from. A missing row means the
            // account holds none of it, which is a real zero rather than an unknown.
            var freeByAsset = new Dictionary<string, decimal>(StringComparer.Ordinal);
            foreach (var entry in account.Balances)
            {
                freeByAsset[entry.Asset] = entry.Free;
            }

            var available = 0m;
            var first = true;
            foreach (var asset in needed)
            {
                var price = priceInQuote(asset);
                if (price <= 0)
                {
                    Log.Trace($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} no {quote} price for {asset}, margin not written");
                    return;
                }

                freeByAsset.TryGetValue(asset, out var free);
                var headroom = 0m;
                if (account.BorrowEnabled)
                {
                    var borrowable = maxBorrowable(asset);
                    if (borrowable == null)
                    {
                        Log.Error($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} empty maxBorrowable reply for {asset}, margin not written");
                        return;
                    }
                    headroom = borrowable.Amount;
                }

                var capacity = (free + headroom) * price;
                if (first || capacity < available)
                {
                    available = capacity;
                    first = false;
                }
            }

            var equity = 0m;
            var liability = 0m;
            foreach (var entry in account.Balances)
            {
                var borrowed = (entry as Messages.MarginBalance)?.Borrowed ?? 0m;
                // Cross margin pads its reply with a row for every listed asset; a row holding
                // nothing and owing nothing contributes zero whatever its price is, so an unknown
                // price there is not a reason to drop the whole write.
                if (entry.Amount == 0 && borrowed == 0)
                {
                    continue;
                }

                var price = priceInQuote(entry.Asset);
                if (price <= 0)
                {
                    if (needed.Contains(entry.Asset))
                    {
                        Log.Trace($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} no {quote} price for traded asset {entry.Asset}, margin not written");
                        return;
                    }

                    // Dust the strategy does not trade and nothing can price (a delisted token, an
                    // airdrop, an LD*/BETH-style row with no market against the quote currency) is
                    // left OUT of the totals rather than blocking the slot: understating equity is
                    // the conservative direction, while one such row would otherwise kill every
                    // margin write for the rest of the run. The exclusion is visible in the log —
                    // the price chain reports each unpriceable asset once per run.
                    continue;
                }

                equity += entry.Amount * price;
                liability += borrowed * price;
            }

            BrokerageDataService.Instance.UpdateMargin(MarketName, new BrokerageDataService.AccountMarginData
            {
                TotalEquity = equity,
                AvailableMargin = available,
                MarginBalance = account.TotalCollateralValueInUSDT,
                InitialMarginRate = account.CollateralMarginLevel,
                MaintenanceMarginRate = account.MarginLevel,
                TotalLiability = liability,
                LastUpdated = DateTime.UtcNow
            });
        }

        /// <summary>This venue's subscribed crypto pairs — the strategy's own trading universe here.</summary>
        private IEnumerable<QuantConnect.Securities.Crypto.Crypto> VenueCryptoSecurities()
        {
            var securities = _algorithm?.Securities;
            if (securities == null)
            {
                return Enumerable.Empty<QuantConnect.Securities.Crypto.Crypto>();
            }

            return securities.Values
                .OfType<QuantConnect.Securities.Crypto.Crypto>()
                .Where(security => security.Symbol.ID.Market == MarketName);
        }

        /// <summary>
        /// The currency the margin slot is denominated in: the quote currency of this venue's pairs.
        /// One strategy runs on one account, so there is normally exactly one; if a run ever mixes
        /// them, the most common one is used and said out loud rather than picked silently.
        /// </summary>
        private string ResolveVenueQuoteCurrency()
        {
            var quotes = VenueCryptoSecurities()
                .GroupBy(security => security.QuoteCurrency.Symbol, StringComparer.Ordinal)
                .OrderByDescending(group => group.Count())
                .ToList();

            if (quotes.Count == 0)
            {
                return null;
            }

            if (quotes.Count > 1)
            {
                Log.Trace($"BinanceBrokerage.ResolveVenueQuoteCurrency(): {MarketName} pairs quote in " +
                    $"{string.Join(", ", quotes.Select(group => $"{group.Key} x{group.Count()}"))}; " +
                    $"margin reported in {quotes[0].Key}");
            }

            return quotes[0].Key;
        }

        /// <summary>
        /// Price of one unit of <paramref name="asset"/> in <paramref name="quote"/>; 0 when unknown.
        /// </summary>
        /// <remarks>
        /// Three links, in order: the subscribed security's own price, then the venue's public ticker,
        /// then nothing. The second link is not a nicety — a cross-margin account routinely holds coins
        /// this strategy never subscribed to (a BNB fee balance, residue from a pair that was dropped),
        /// and those cannot be priced from <c>Securities</c> at all. Without the fallback one such coin
        /// would block every margin write for the rest of the run, quietly, at Trace level.
        /// A still-unpriced asset is reported ONCE per asset per run: it is a standing condition, and
        /// repeating it every 60 seconds would bury the events worth reading.
        /// </remarks>
        /// <param name="asset">Asset to price.</param>
        /// <param name="quote">Currency to price it in.</param>
        /// <param name="ticker">Public ticker read, by Binance symbol; null reply means "no price".</param>
        internal decimal PriceInQuote(string asset, string quote, Func<string, Messages.PriceTicker> ticker)
        {
            if (string.Equals(asset, quote, StringComparison.Ordinal))
            {
                return 1m;
            }

            var security = VenueCryptoSecurities().FirstOrDefault(s =>
                string.Equals(s.BaseCurrency.Symbol, asset, StringComparison.Ordinal) &&
                string.Equals(s.QuoteCurrency.Symbol, quote, StringComparison.Ordinal));

            if (security != null && security.Price > 0)
            {
                return security.Price;
            }

            var brokerageSymbol = $"{asset}{quote}";
            try
            {
                var price = ticker(brokerageSymbol)?.Price ?? 0m;
                if (price > 0)
                {
                    return price;
                }
            }
            catch (Exception exception)
            {
                LogUnpricedOnce(asset, quote, exception.Message);
                return 0m;
            }

            LogUnpricedOnce(asset, quote, $"{brokerageSymbol} has no price");
            return 0m;
        }

        private void LogUnpricedOnce(string asset, string quote, string reason)
        {
            lock (_marginLogLock)
            {
                if (!_unpricedAssetsLogged.Add(asset))
                {
                    return;
                }
            }

            Log.Error($"BinanceBrokerage.PriceInQuote(): {MarketName} cannot price {asset} in {quote} ({reason}); " +
                "the margin write that needs this price is skipped (cross margin) or leaves the asset out (portfolio margin) while this account holds it");
        }

        /// <summary>
        /// Says which assets the account-wide capacity is a minimum over, once per distinct set: a
        /// reader looking at one number has no other way to know an unexpected pair dragged it down.
        /// </summary>
        private void LogNeededAssetsOnce(HashSet<string> needed, string quote)
        {
            var line = string.Join(", ", needed.OrderBy(asset => asset, StringComparer.Ordinal));
            lock (_marginLogLock)
            {
                if (_loggedNeededAssets == line)
                {
                    return;
                }
                _loggedNeededAssets = line;
            }

            Log.Trace($"BinanceBrokerage.WriteCrossMarginMargin(): {MarketName} available margin is the minimum over " +
                $"[{line}], quoted in {quote}");
        }

        /// <summary>
        /// True only when this brokerage instance fronts a pure cash Spot wallet (not Cross Margin,
        /// not Futures, not Portfolio Margin) whose free balances should be published to
        /// <see cref="BrokerageDataService"/> to guard split-account Spot buys.
        /// Note: intentionally does NOT reject <c>_algorithm.BrokerageModel.AccountType == Margin</c>,
        /// because under <c>CompositeBrokerage</c> the outer <c>CompositeBrokerageModel</c> defaults
        /// to <c>AccountType.Margin</c> (for the UM Futures leg) while the inner Spot brokerage runs
        /// pure cash Spot (<see cref="BinanceSpotRestApiClient"/> / <see cref="BinanceGlobalSpotRestApiClient"/>).
        /// </summary>
        protected virtual bool PublishesSpotFreeCash =>
            GetSupportedSecurityType() == SecurityType.Crypto &&
            _connectionMode != BinanceConnectionMode.CrossMarginToken &&
            (_apiClientLazy?.IsValueCreated != true || ApiClient is BinanceSpotRestApiClient);

        /// <summary>
        /// Publishes pure Spot free (unlocked) balances to <see cref="BrokerageDataService"/> so
        /// split-account sizing guards know the real Spot wallet free cash separately from any
        /// Futures wallet summed into Lean's <c>CashBook</c>.
        /// </summary>
        internal void PublishSpotFreeCash(IEnumerable<Messages.BalanceEntry> balances)
        {
            if (balances == null || string.IsNullOrWhiteSpace(MarketName))
            {
                return;
            }

            var freeByAsset = new Dictionary<string, decimal>(StringComparer.OrdinalIgnoreCase);
            foreach (var entry in balances)
            {
                if (entry == null || string.IsNullOrWhiteSpace(entry.Asset))
                {
                    continue;
                }

                freeByAsset[entry.Asset.LazyToUpper()] = entry.Free;
            }

            BrokerageDataService.Instance.UpdateSpotFreeCash(MarketName, freeByAsset, DateTime.UtcNow);
        }

        /// <summary>
        /// One sweep, plus the margin write for the account types that have one. Cross margin is the
        /// only client whose <c>/account</c> reply carries the borrowing fields, and the reply is read
        /// ONCE here and shared with the margin write: two reads of the same endpoint a moment apart
        /// can disagree, which would have the slot describe an account the balances never saw.
        /// </summary>
        protected virtual List<Holding> SweepAccountWithMargin(BinanceBaseRestApiClient apiClient)
        {
            // USD-M Futures overrides this method in BinanceFuturesBrokerage to publish the margin
            // slot from a single GET /fapi/v2/account call; Portfolio Margin overrides it in
            // BinancePortfolioMarginBrokerage. Coin-M Futures stays on the base path (coin-margined).
            if (apiClient is not BinanceCrossMarginRestApiClient crossMargin)
            {
                var publishSpotFreeCash = PublishesSpotFreeCash && apiClient is BinanceSpotRestApiClient;
                return SweepAccount(
                    () =>
                    {
                        var balances = apiClient.GetCashBalance();
                        if (publishSpotFreeCash && balances != null)
                        {
                            PublishSpotFreeCash(balances);
                        }
                        return balances;
                    },
                    apiClient.GetAccountHoldings);
            }

            Messages.AccountInformation account = null;
            return SweepAccount(
                () =>
                {
                    account = crossMargin.GetAccountInformation();
                    return BinanceBaseRestApiClient.ToCashBalances(account);
                },
                crossMargin.GetAccountHoldings,
                () =>
                {
                    var quote = ResolveVenueQuoteCurrency();
                    if (quote == null)
                    {
                        Log.Trace($"BinanceBrokerage.SweepAccountWithMargin(): {MarketName} has no subscribed crypto pair, margin not written");
                        return;
                    }

                    // One price per asset per sweep: the same asset is asked about twice (once for
                    // capacity, once for equity), and each miss on the first link costs a ticker
                    // request. The memo lives for this sweep only — a price cached across sweeps
                    // would be a stale number wearing a fresh LastUpdated.
                    var priced = new Dictionary<string, decimal>(StringComparer.Ordinal);

                    WriteCrossMarginMargin(
                        account,
                        crossMargin.GetMaxBorrowable,
                        asset =>
                        {
                            if (!priced.TryGetValue(asset, out var price))
                            {
                                price = PriceInQuote(asset, quote, symbol => crossMargin.GetTicker(symbol));
                                priced[asset] = price;
                            }
                            return price;
                        },
                        quote);
                });
        }

        private Timer _reconnectTimer;
        private Lazy<BinanceBaseRestApiClient> _apiClientLazy;
        private string _restApiUrl;
        private BinanceBaseRestApiClient _publicApiClient;
        private readonly object _publicApiClientLock = new();

        private BrokerageConcurrentMessageHandler<WebSocketMessage> _messageHandler;
        private Dictionary<TickType, DataQueueHandlerSubscriptionManager> SubscriptionManagers { get; set; }

        private bool _unsupportedAssetHistoryLogged;
        private bool _unsupportedResolutionHistoryLogged;
        private bool _unsupportedTickTypeHistoryLogged;
        private bool _invalidTimeRangeHistoryLogged;

        /// <summary>
        /// Binance Spot allows up to 1024 streams per WebSocket connection; each symbol subscribes 3 streams
        /// (trade + bookTicker + depth20@100ms), giving floor(1024 / 3) = 341 symbols per connection.
        /// </summary>
        protected virtual int MaximumSymbolsPerConnection => 341;

        /// <summary>
        /// Identifies how the user data WebSocket stream is authenticated and maintained.
        /// </summary>
        private BinanceConnectionMode _connectionMode;

        /// <summary>
        /// The data-plane channel this instance's listen-key probe reports into, or <c>null</c> when
        /// the instance has no such probe.
        /// </summary>
        /// <remarks>
        /// The channel name carries an implied staleness threshold (the adjudicator allows 2x the
        /// probe's interval), so one name cannot cover modes whose intervals differ by 47x:
        /// <list type="bullet">
        ///   <item><see cref="BinanceConnectionMode.CrossMarginToken"/> re-creates the token every
        ///   23.5 hours, so it reports into <c>listen-key-daily</c>. Reporting it as
        ///   <c>listen-key</c> would breach the 30-minute channel's threshold within the hour and
        ///   alarm continuously on a perfectly healthy connection.</item>
        ///   <item><see cref="BinanceConnectionMode.WsApiSignature"/> has no listen key at all — it
        ///   signs each request instead — so it reports nothing. The tempting alternative, one stamp
        ///   on <c>WebSocket.Open</c>, is worse than silence: that timestamp goes stale and stays
        ///   stale forever, a permanent false alarm. With no stamp the adjudicator says "没验到"
        ///   for this venue, which is the true state. A ws-level probe for this mode is future work.</item>
        /// </list>
        /// </remarks>
        private string ListenKeyChannel => _connectionMode switch
        {
            BinanceConnectionMode.StandardListenKey => "listen-key",
            BinanceConnectionMode.CrossMarginToken => "listen-key-daily",
            // A mode nobody has classified yet reports nothing: inheriting some other mode's
            // threshold is the bug this property exists to prevent, and no stamp fails loud.
            _ => null
        };

        private string _listenKey;
        /// <summary>
        /// Listen key for authenticating Binance user data stream websocket sessions
        /// used to receive order updates across all account types
        /// (US, Futures, Coin Futures, Margin, and Cross Margin).
        /// </summary>
        private string ListenKey
        {
            get => _listenKey;
            set
            {
                _listenKey = value;
                Log.Trace($"{nameof(BinanceBrokerage)}: Listen key was updated.");
            }
        }

        protected BinanceBaseRestApiClient ApiClient => _apiClientLazy?.Value;
        protected string MarketName { get; set; }

        /// <summary>
        /// Returns the initialized symbol mapper, lazily creating one for <see cref="MarketName"/>
        /// when a public read runs before <see cref="Initialize"/>.
        /// </summary>
        protected ISymbolMapper GetSymbolMapper()
        {
            return _symbolMapper ??= new SymbolPropertiesDatabaseSymbolMapper(MarketName ?? Market.Binance);
        }

        /// <summary>
        /// Returns a REST client suitable for public read-only market-data endpoints without
        /// triggering lazy authenticated initialization (<c>CreateListenKey</c>).
        /// </summary>
        protected BinanceBaseRestApiClient GetPublicApiClient()
        {
            if (_apiClientLazy?.IsValueCreated == true)
            {
                return ApiClient;
            }

            lock (_publicApiClientLock)
            {
                if (_publicApiClient == null)
                {
                    var rateLimiter = _webApiRateLimiter ??= GetRateLimiter(_job?.DeploymentTarget ?? DeploymentTarget.LocalPlatform);
                    _publicApiClient = GetApiClient(GetSymbolMapper(), null, _restApiUrl, null, null, rateLimiter);
                }

                return _publicApiClient;
            }
        }

        /// <summary>
        /// Gets or sets the trade channel used for streaming trade information.
        /// </summary>
        /// <remarks>
        /// The <see cref="TradeChannelName"/> property represents the specific trade channel utilized for streaming trade data.
        /// It is initialized with the constant value <see cref="TradeChannels.SpotTradeChannelName"/>, indicating the use of
        /// Spot Trade Streams by default.
        /// </remarks>
        /// <value>
        /// The default value is the channel name for Spot Trade Streams: <c>trade</c>.
        /// </value>
        protected virtual string TradeChannelName { get; } = TradeChannels.SpotTradeChannelName;

        /// <summary>
        /// Enables or disables concurrent processing of messages to and from the brokerage.
        /// </summary>
        public override bool ConcurrencyEnabled => true;

        /// <summary>
        /// Parameterless constructor for brokerage
        /// </summary>
        public BinanceBrokerage() : this(Market.Binance)
        {
        }

        /// <summary>
        /// Constructor for brokerage
        /// </summary>
        public BinanceBrokerage(string marketName) : base(marketName)
        {
            MarketName = marketName;
        }

        /// <summary>
        /// Constructor for brokerage
        /// </summary>
        /// <param name="apiKey">api key</param>
        /// <param name="apiSecret">api secret</param>
        /// <param name="restApiUrl">The rest api url</param>
        /// <param name="webSocketBaseUrl">The web socket base url</param>
        /// <param name="orderWebSocketBaseUrl">The order web socket base url</param>
        /// <param name="algorithm">the algorithm instance is required to retrieve account type</param>
        /// <param name="aggregator">the aggregator for consolidating ticks</param>
        /// <param name="job">The live job packet</param>
        public BinanceBrokerage(string apiKey, string apiSecret, string restApiUrl, string webSocketBaseUrl, string orderWebSocketBaseUrl, IAlgorithm algorithm, IDataAggregator aggregator, LiveNodePacket job)
            : this(apiKey, apiSecret, restApiUrl, webSocketBaseUrl, orderWebSocketBaseUrl, algorithm, aggregator, job, Market.Binance)
        {
        }

        /// <summary>
        /// Constructor for brokerage
        /// </summary>
        /// <param name="apiKey">api key</param>
        /// <param name="apiSecret">api secret</param>
        /// <param name="restApiUrl">The rest api url</param>
        /// <param name="webSocketBaseUrl">The web socket base url</param>
        /// <param name="orderWebSocketBaseUrl">The order web socket base url</param>
        /// <param name="algorithm">the algorithm instance is required to retrieve account type</param>
        /// <param name="aggregator">the aggregator for consolidating ticks</param>
        /// <param name="job">The live job packet</param>
        /// <param name="marketName">Actual market name</param>
        public BinanceBrokerage(string apiKey, string apiSecret, string restApiUrl, string webSocketBaseUrl, string orderWebSocketBaseUrl, IAlgorithm algorithm, IDataAggregator aggregator, LiveNodePacket job, string marketName)
            : base(marketName)
        {
            Initialize(
                webSocketBaseUrl,
                orderWebSocketBaseUrl,
                restApiUrl,
                apiKey,
                apiSecret,
                algorithm,
                aggregator,
                job,
                marketName
            );
        }

        #region IBrokerage

        private readonly object _orderStreamStatusLock = new();
        private long _orderStreamRevision;
        private volatile bool _privateStreamReady;
        private volatile bool _disposed;
        private string _pendingUserStreamSubscribeId;
        private TaskCompletionSource<bool> _subscribeAckTcs;
        private DateTime? _orderStreamStatusUpdatedUtc;
        private string _orderStreamStatusReason = "private order stream not connected";
        private DateTime _lastUserMessageUtc;

        /// <summary>
        /// Maximum time <see cref="Connect(string)"/> waits for the WS-API <c>userDataStream.subscribe.*</c>
        /// 200 ACK after the socket opens. Exposed internally so unit tests can keep timeouts tight.
        /// </summary>
        internal TimeSpan PrivateSubscribeAckTimeout { get; set; } = TimeSpan.FromSeconds(15);

        /// <summary>
        /// Current readiness evidence for this trading instance's private user data stream.
        /// DQH-only instances (<c>_algorithm == null</c>) never authenticate a private stream and report
        /// <see cref="PrivateOrderStreamReadiness.Unverified"/>; trading instances fail closed to
        /// <see cref="PrivateOrderStreamReadiness.NotReady"/> unless the private socket is open and its
        /// authentication/subscription has been confirmed for the current connection.
        /// </summary>
        public PrivateOrderStreamReadiness OrderStreamReadiness
        {
            get
            {
                if (IsDataQueueHandlerOnly)
                {
                    return PrivateOrderStreamReadiness.Unverified;
                }

                return !_disposed && _privateStreamReady && WebSocket?.IsOpen == true
                    ? PrivateOrderStreamReadiness.Ready
                    : PrivateOrderStreamReadiness.NotReady;
            }
        }

        /// <summary>
        /// Monotonic evidence revision, incremented whenever private-stream authentication or
        /// subscription evidence is invalidated or the trading session is replaced.
        /// </summary>
        public long OrderStreamRevision => Interlocked.Read(ref _orderStreamRevision);

        /// <summary>
        /// UTC timestamp of the last private order stream readiness transition or invalidation.
        /// </summary>
        public DateTime? OrderStreamStatusUpdatedUtc
        {
            get
            {
                lock (_orderStreamStatusLock)
                {
                    return _orderStreamStatusUpdatedUtc;
                }
            }
        }

        /// <summary>
        /// Human-readable reason for the current private order stream readiness state.
        /// </summary>
        public string OrderStreamStatusReason
        {
            get
            {
                lock (_orderStreamStatusLock)
                {
                    return _orderStreamStatusReason;
                }
            }
        }

        /// <summary>
        /// Creates the WebSocket client used for the private user data stream. Virtual so offline
        /// unit tests can inject a deterministic fake socket without reaching the network.
        /// </summary>
        protected virtual IWebSocket CreateWebSocket() => new WebSocketClientWrapper();

        private volatile bool _symbolPropertiesSynced;

        /// <summary>
        /// Tracks whether <see cref="SyncSymbolProperties"/> has completed a successful sync
        /// from the venue's public <c>exchangeInfo</c> endpoint during this run.
        /// </summary>
        protected bool SymbolPropertiesSynced
        {
            get => _symbolPropertiesSynced;
            set => _symbolPropertiesSynced = value;
        }

        /// <summary>
        /// Checks if the websocket connection is connected or in the process of connecting
        /// WebSocket is responsible for Binance UserData stream only.
        /// </summary>
        public override bool IsConnected => _apiClientLazy?.IsValueCreated != true || WebSocket?.IsOpen == true;

        /// <summary>
        /// Creates wss connection
        /// </summary>
        public override void Connect()
        {
            var syncedNow = false;
            if (!_symbolPropertiesSynced)
            {
                // Trading rules come from the exchange, not from the csv snapshot - before any
                // Security is constructed (BrokerageSetupHandler connects first, initializes after).
                // Must run BEFORE the IsConnected early-return: at startup either _apiClientLazy has
                // not been created yet (IsConnected == true) or GetCashBalance()/GetAccountHoldings()
                // already opened the private WS (WebSocket.IsOpen == true -> IsConnected == true).
                SyncSymbolProperties();
                syncedNow = true;
            }

            if (IsConnected)
                return;

            if (!syncedNow)
            {
                // Daily 23.5h reconnect or reconnect after disconnect: refresh exchange rules
                // without double-fetching when we already ran above.
                SyncSymbolProperties();
            }

            // cannot reach this code if rest api client is not created
            // WebSocket is  responsible for Binance UserData stream only
            // as a result we don't need to connect user data stream if BinanceBrokerage is used as DQH only
            // or until Algorithm is actually initialized
            ListenKey = ApiClient.CreateListenKey();
            Connect(ApiClient.SessionId ?? ListenKey);
        }

        /// <summary>
        /// FORK: pulls this venue's exchangeInfo from the host the client trades against and writes
        /// every row into the in-memory <see cref="SymbolPropertiesDatabase"/> (rows the csv lacks are
        /// created). Live runs therefore never depend on the csv being current for this venue; the
        /// csv is the backtest snapshot. Mechanism and invariants: <see cref="VenueSymbolPropertiesSync"/>.
        /// </summary>
        /// <remarks>
        /// Fetch failure is reported at Error and trading continues on the csv - "could not fetch" is
        /// not "nothing to correct", so it must not pass silently. Never throws: a public endpoint
        /// hiccup must not turn into a failed Connect.
        /// </remarks>
        protected virtual void SyncSymbolProperties()
        {
            try
            {
                var info = GetPublicApiClient().GetExchangeInfo();
                if (info?.Symbols == null || info.Symbols.Length == 0)
                {
                    Log.Error($"{GetType().Name}.SyncSymbolProperties(): could not fetch exchangeInfo - " +
                              "trading rules were NOT synced from the exchange this run; " +
                              "symbol-properties-database.csv values are in force and may not match this environment.");
                    return;
                }

                var rows = GetSupportedSecurityType() == SecurityType.CryptoFuture
                    ? BinanceExchangeInfoParser.ParseFutures(MarketName, info)
                    : BinanceExchangeInfoParser.ParseSpot(MarketName, info);
                VenueSymbolPropertiesSync.Apply($"{MarketName}/{GetType().Name}", rows);
                _symbolPropertiesSynced = true;
            }
            catch (Exception exception)
            {
                Log.Error($"{GetType().Name}.SyncSymbolProperties(): {exception.Message} - " +
                          "trading rules were NOT synced from the exchange this run.");
            }
        }

        /// <summary>
        /// Closes the websockets connection
        /// </summary>
        public override void Disconnect()
        {
            InvalidatePrivateOrderStream("disconnect requested");

            if (WebSocket?.IsOpen != true)
                return;

            _reconnectTimer?.Stop();
            WebSocket.Close();
        }

        /// <summary>
        /// Gets all open positions
        /// </summary>
        /// <returns>The list of all account holdings</returns>
        public override List<Holding> GetAccountHoldings()
        {
            // The engine calls this once at setup, well before the 60s timer's first tick: without a
            // sweep here the data plane would have no positions-snapshot stamp for the first minute
            // of the run, and every leg at this venue would read as "没验到" during exactly the window
            // a fresh start is most likely to be wrong. The sweep hands back the list it read so the
            // engine is seeded from the same numbers the data plane holds — for the futures clients
            // both reads come off /account, and asking twice can return two different answers.
            var holdings = IsDataQueueHandlerOnly
                ? null
                : SweepAccountWithMargin(ApiClient);

            // Null means the sweep was skipped or failed, so it read nothing to hand over.
            holdings ??= ApiClient.GetAccountHoldings();
            if (holdings.Count > 0)
            {
                return holdings;
            }
            return base.GetAccountHoldings(_job?.BrokerageData, _algorithm.Securities.Values);
        }

        /// <summary>
        /// Gets the total account cash balance for specified account type
        /// </summary>
        /// <returns></returns>
        public override List<CashAmount> GetCashBalance()
        {
            var apiClient = ApiClient;
            var balances = apiClient.GetCashBalance();
            if (balances == null)
                return new List<CashAmount>();

            if (PublishesSpotFreeCash && apiClient is BinanceSpotRestApiClient)
            {
                PublishSpotFreeCash(balances);
            }

            if (!balances.Any())
                return new List<CashAmount>();

            if (balances.Any(b => b.Asset.Equals("BNFCR", StringComparison.InvariantCultureIgnoreCase)))
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "BinanceFuturesCreditsTradingMode",
                    "Binance Futures Credits Trading Mode detected. " +
                    "Margin will be calculated using all available collateral assets in the account."));
            }

            return balances
                .Select(b => new CashAmount(b.Amount, b.Asset.LazyToUpper()))
                .ToList();
        }

        /// <summary>
        /// Gets all orders not yet closed
        /// </summary>
        /// <returns></returns>
        public override List<Order> GetOpenOrders()
        {
            var orders = ApiClient.GetOpenOrders();
            List<Order> list = new List<Order>();
            foreach (var item in orders)
            {
                if (TryCreateLeanOrder(item, out var order))
                {
                    list.Add(order);
                }
            }

            return list;
        }

        /// <summary>
        /// Attempts to create a Lean <see cref="Order"/> from a Binance <see cref="Messages.OpenOrder"/>.
        /// Sets <see cref="Order.BrokerId"/> on success.
        /// Returns <c>false</c> for unsupported order types.
        /// </summary>
        internal bool TryCreateLeanOrder(Messages.OpenOrder item, out Order order)
        {
            var orderQuantity = item.Quantity;
            var orderLeanSymbol = _symbolMapper.GetLeanSymbol(item.Symbol, item.SecurityType ?? GetSupportedSecurityType(), MarketName);
            var orderTime = Time.UnixMillisecondTimeStampToDateTime(item.Time);
            // Order.Tag's setter is internal, so this is the only place a cross-assembly brokerage
            // can hand it a value — the ledger recovery flow (Engine/TransactionHandlers) reads it
            // via o => o.Tag to auto-claim orders collected back from the exchange at startup.
            var clientOrderId = item.ClientOrderId ?? string.Empty;

            switch (item.Type.LazyToUpper())
            {
                case "MARKET":
                    order = new MarketOrder(orderLeanSymbol, orderQuantity, orderTime, clientOrderId);
                    break;

                case "LIMIT":
                case "LIMIT_MAKER":
                    order = new LimitOrder(orderLeanSymbol, orderQuantity, item.Price, orderTime, clientOrderId);
                    break;

                case "STOP_LOSS":
                case "TAKE_PROFIT" when orderLeanSymbol.SecurityType == SecurityType.Crypto:
                    order = new StopMarketOrder(orderLeanSymbol, orderQuantity, item.StopPrice, orderTime, clientOrderId);
                    break;

                case "STOP_LOSS_LIMIT":
                case "TAKE_PROFIT_LIMIT":
                case "STOP" or "TAKE_PROFIT" when orderLeanSymbol.SecurityType == SecurityType.CryptoFuture:
                    order = new StopLimitOrder(orderLeanSymbol, orderQuantity, item.StopPrice, item.Price, orderTime, clientOrderId);
                    break;

                case "STOP_MARKET":
                    order = new StopMarketOrder(orderLeanSymbol, orderQuantity, item.StopPrice, orderTime, clientOrderId);
                    break;

                default:
                    order = null;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, -1,
                        "BinanceBrokerage.GetOpenOrders: Unsupported order type returned from brokerage: " + item.Type));
                    return false;
            }

            order.BrokerId.Add(item.Id);
            order.Status = ConvertOrderStatus(item.Status);
            return true;
        }

        /// <summary>
        /// Builds and registers the client order id sent as <c>newClientOrderId</c>. Binance
        /// currently sends none at all, so a restart cannot attribute any inbound fill to a
        /// strategy — the ledger is what fixes that. Returns null (omit the parameter) when no
        /// ledger is wired, or when the REST client says this order type does not accept a client
        /// key (Futures algo/conditional orders use a different endpoint and parameter name,
        /// <c>clientAlgoId</c>, out of scope here) — registering an intent for a key that is never
        /// actually sent would leave a permanently-open, unacked ledger entry.
        /// </summary>
        /// <remarks>Not virtual: this is the one path that hands out ledger keys, and a
        /// subclass silently overriding it would be a silent way to bypass the ledger.</remarks>
        internal string BuildClientOrderId(Order order)
        {
            if (!ApiClient.SupportsClientOrderId(order.Type))
            {
                if (!_algoOrderLedgerWarningLogged)
                {
                    _algoOrderLedgerWarningLogged = true;
                    Log.Error($"BinanceBrokerage.BuildClientOrderId(): order type {order.Type} for order {order.Id} " +
                              "routes through an endpoint this REST client does not support a ledger key for (Futures " +
                              "algo/conditional orders use clientAlgoId, out of scope here) — no ledger key will be " +
                              "sent. Fills for orders of this type placed this run cannot be attributed to a strategy " +
                              "group after a restart, and a crash mid-flight leaves no evidence for OrderLedgerRecovery " +
                              "to reconcile against. This is a one-time warning; every subsequent order of this kind " +
                              "this run hits the same fallback.");
                }
                return null;
            }

            var ledger = Ledger;
            if (ledger == null)
            {
                if (!_ledgerWarningLogged)
                {
                    _ledgerWarningLogged = true;
                    Log.Error($"BinanceBrokerage.BuildClientOrderId(): no OrderLedger wired for order {order.Id} " +
                              "— no newClientOrderId will be sent. Fills for orders placed this run cannot be " +
                              "attributed to a strategy group after a restart. This is a one-time warning; every " +
                              "subsequent order this run hits the same fallback.");
                }
                return null;
            }

            var constraint = order.SecurityType == SecurityType.CryptoFuture ? FuturesKeyConstraint : SpotKeyConstraint;
            return ledger.RegisterIntent(order, MarketName, constraint);
        }

        /// <summary>
        /// Records the exchange's acceptance of the order in the ledger. A false return means the
        /// ledger has no matching intent — every inbound report for this order will fail to
        /// resolve against it from here on, which is a halt condition, not a line to scroll past.
        ///
        /// Shared by two call shapes: <see cref="PlaceOrder"/>, which has just registered the
        /// intent and has no <see cref="LedgerEntry"/> snapshot to check (<paramref name="entry"/>
        /// is null, so the Intent-state guard below is skipped), and the inbound backfill path
        /// (<c>OnFillOrder</c>/<c>OnNewBrokerageOrder</c>), which passes the entry it already
        /// resolved via <c>TryResolve</c> so an already-Acked entry is a silent no-op instead of a
        /// second <c>RecordAck</c> call. <paramref name="callerName"/> names the caller for the log
        /// line — this one helper backs log messages that used to say "PlaceOrder" or "OnFillOrder"
        /// depending on which copy was hit, and a single shared implementation can't hardcode either.
        /// </summary>
        internal void RecordAckOrAlarm(QuantConnect.Interfaces.IOrderLedger ledger, string clientOrderId, string exchangeOrderId,
            int leanOrderId, string callerName, LedgerEntry entry = null)
        {
            if (clientOrderId == null || ledger == null)
            {
                return;
            }

            if (entry != null && entry.State != LedgerEntryState.Intent)
            {
                return;
            }

            if (!ledger.RecordAck(clientOrderId, exchangeOrderId))
            {
                var ackMessage = $"OrderLedger.RecordAck() rejected clOrdId {clientOrderId} " +
                    $"(order {leanOrderId}, exchange order {exchangeOrderId}) — the ledger has no " +
                    "matching intent. Fills for this order may never resolve to it.";
                Log.Error($"BinanceBrokerage.{callerName}(): {ackMessage}");
                _algorithm?.Error(ackMessage);
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Error, "ORDER_LEDGER_ACK_FAILED", ackMessage));
            }
        }

        /// <summary>
        /// Closes the ledger intent. From <see cref="PlaceOrder"/> this is called ONLY when the
        /// caller has already established this is a confirmed rejection (see
        /// <see cref="BinanceBaseRestApiClient.IsConfirmedRejection"/> — notably, Binance's generic
        /// -2010 code covers both "duplicate clientOrderId" and genuine rejections such as
        /// insufficient balance, and only the message text distinguishes them; a duplicate-id
        /// rejection means the order is already live at the exchange and must NOT be closed).
        /// Anything not routed through here at all — timeouts, network errors, malformed responses
        /// — must keep the Intent open as evidence for the next startup's
        /// <c>OrderLedgerRecovery</c> to reconcile against the exchange.
        ///
        /// Shared with the inbound terminal-report path (<c>OnFillOrder</c>), which passes the
        /// entry it already resolved via <c>TryResolve</c> so a duplicate terminal report — e.g. a
        /// WS echo of a REST-driven cancel arriving after the ledger is already Closed — is a
        /// no-op instead of a second <c>Amend</c> line (<c>OrderLedger.Amend</c> always appends;
        /// only this state check makes repeated calls idempotent). <paramref name="entry"/> is null
        /// from <see cref="PlaceOrder"/>, which has no snapshot to check.
        /// </summary>
        internal void RecordClosedOrAlarm(QuantConnect.Interfaces.IOrderLedger ledger, string clientOrderId, int leanOrderId,
            string callerName, LedgerEntry entry = null)
        {
            if (clientOrderId == null || ledger == null)
            {
                return;
            }

            if (entry != null && entry.State == LedgerEntryState.Closed)
            {
                return;
            }

            if (!ledger.RecordClosed(clientOrderId))
            {
                var message = $"OrderLedger.RecordClosed() rejected clOrdId {clientOrderId} " +
                    $"(order {leanOrderId}) — the ledger has no matching intent.";
                Log.Error($"BinanceBrokerage.{callerName}(): {message}");
                _algorithm?.Error(message);
            }
        }

        /// <summary>
        /// Places a new order and assigns a new broker ID to the order
        /// </summary>
        /// <param name="order">The order to be placed</param>
        /// <returns>True if the request for a new order has been placed, false otherwise</returns>
        public override bool PlaceOrder(Order order)
        {
            if (!CanSubscribe(order.Symbol))
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, -1, $"Symbol is not supported {order.Symbol}"));
                return false;
            }
            var submitted = false;
            var clientOrderId = BuildClientOrderId(order);

            _messageHandler.WithLockedStream(() =>
            {
                submitted = ApiClient.PlaceOrder(
                    order,
                    clientOrderId,
                    exchangeOrderId => RecordAckOrAlarm(Ledger, clientOrderId, exchangeOrderId, order.Id, nameof(PlaceOrder)),
                    () => RecordClosedOrAlarm(Ledger, clientOrderId, order.Id, nameof(PlaceOrder)));
            });

            return submitted;
        }

        /// <summary>
        /// Updates the order with the same id
        /// </summary>
        /// <param name="order">The new order information</param>
        /// <returns>True if the request was made for the order to be updated, false otherwise</returns>
        public override bool UpdateOrder(Order order)
        {
            throw new NotSupportedException("BinanceBrokerage.UpdateOrder: Order update not supported. Please cancel and re-create.");
        }

        /// <summary>
        /// Cancels the order with the specified ID
        /// </summary>
        /// <param name="order">The order to cancel</param>
        /// <returns>True if the request was submitted for cancellation, false otherwise</returns>
        public override bool CancelOrder(Order order)
        {
            var submitted = false;

            _messageHandler.WithLockedStream(() =>
            {
                submitted = ApiClient.CancelOrder(order);
            });

            return submitted;
        }

        /// <summary>
        /// Gets the history for the requested security
        /// </summary>
        /// <param name="request">The historical data request</param>
        /// <returns>An enumerable of bars covering the span specified in the request</returns>
        public override IEnumerable<BaseData> GetHistory(Data.HistoryRequest request)
        {
            if (!CanSubscribe(request.Symbol))
            {
                if (!_unsupportedAssetHistoryLogged)
                {
                    _unsupportedAssetHistoryLogged = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "InvalidSymbol",
                        $"{request.Symbol} is not supported, no history returned"));
                }

                return null;
            }

            if (request.Resolution == Resolution.Tick || request.Resolution == Resolution.Second)
            {
                if (!_unsupportedResolutionHistoryLogged)
                {
                    _unsupportedResolutionHistoryLogged = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "InvalidResolution",
                        $"{request.Resolution} resolution is not supported, no history returned"));
                }

                return null;
            }

            if (request.TickType != TickType.Trade)
            {
                if (!_unsupportedTickTypeHistoryLogged)
                {
                    _unsupportedTickTypeHistoryLogged = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "InvalidTickType",
                        $"{request.TickType} tick type not supported, no history returned"));
                }

                return null;
            }

            if (request.StartTimeUtc >= request.EndTimeUtc)
            {
                if (!_invalidTimeRangeHistoryLogged)
                {
                    _invalidTimeRangeHistoryLogged = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "InvalidDateRange",
                        "The history request start date must precede the end date, no history returned"));
                }
                return null;
            }

            return GetHistoryImpl(request);
        }

        private IEnumerable<BaseData> GetHistoryImpl(Data.HistoryRequest request)
        {
            var period = request.Resolution.ToTimeSpan();
            var restApiClient = _apiClientLazy?.IsValueCreated == true
                ? ApiClient
                : GetApiClient(_symbolMapper, null, null, null, null, _webApiRateLimiter);
            foreach (var kline in restApiClient.GetHistory(request))
            {
                yield return new TradeBar()
                {
                    Time = Time.UnixMillisecondTimeStampToDateTime(kline.OpenTime),
                    Symbol = request.Symbol,
                    Low = kline.Low,
                    High = kline.High,
                    Open = kline.Open,
                    Close = kline.Close,
                    Volume = kline.Volume,
                    Value = kline.Close,
                    DataType = MarketDataType.TradeBar,
                    Period = period
                };
            }
        }

        /// <summary>
        /// Wss message handler
        /// </summary>
        /// <param name="sender"></param>
        /// <param name="e"></param>
        protected override void OnMessage(object sender, WebSocketMessage e)
        {
            _messageHandler.HandleNewMessage(e);
        }

        #endregion IBrokerage

        #region IDataQueueHandler

        /// <summary>
        /// Sets the job we're subscribing for
        /// </summary>
        /// <param name="job">Job we're subscribing for</param>
        public void SetJob(LiveNodePacket job)
        {
            var aggregator = Composer.Instance.GetExportedValueByTypeName<IDataAggregator>(
                Config.Get("data-aggregator", "QuantConnect.Lean.Engine.DataFeeds.AggregationManager"), forceTypeNameOnExisting: false);

            SetJobInit(job, aggregator);

            if (!IsConnected)
            {
                Connect();
            }
        }

        protected virtual void SetJobInit(LiveNodePacket job, IDataAggregator aggregator)
        {
            Initialize(
                dataWsUrl: job.BrokerageData["binance-websocket-url"],
                orderWsUrl: null,
                restApiUrl: job.BrokerageData["binance-api-url"],
                apiKey: job.BrokerageData["binance-api-key"],
                apiSecret: job.BrokerageData["binance-api-secret"],
                algorithm: null,
                aggregator,
                job,
                Market.Binance
            );
        }

        /// <summary>
        /// Subscribe to the specified configuration
        /// </summary>
        /// <param name="dataConfig">defines the parameters to subscribe to a data feed</param>
        /// <param name="newDataAvailableHandler">handler to be fired on new data available</param>
        /// <returns>The new enumerator for this subscription request</returns>
        public IEnumerator<BaseData> Subscribe(SubscriptionDataConfig dataConfig, EventHandler newDataAvailableHandler)
        {
            if (!CanSubscribe(dataConfig.Symbol))
            {
                return null;
            }

            var enumerator = _aggregator.Add(dataConfig, newDataAvailableHandler);
            var subscriptionManager = ResolveSubscriptionManager(dataConfig);
            if (subscriptionManager != null)
            {
                subscriptionManager.Subscribe(dataConfig);
            }

            return enumerator;
        }

        /// <summary>
        /// Removes the specified configuration
        /// </summary>
        /// <param name="dataConfig">Subscription config to be removed</param>
        public void Unsubscribe(SubscriptionDataConfig dataConfig)
        {
            var subscriptionManager = ResolveSubscriptionManager(dataConfig);
            if (subscriptionManager != null)
            {
                subscriptionManager.Unsubscribe(dataConfig);
            }
            _aggregator.Remove(dataConfig);
        }

        /// <summary>The manager that carries this config; by tick type alone unless a subclass splits by product.</summary>
        protected virtual DataQueueHandlerSubscriptionManager ResolveSubscriptionManager(SubscriptionDataConfig dataConfig) =>
            SubscriptionManagers.TryGetValue(dataConfig.TickType, out var manager) ? manager : null;

        /// <summary>
        /// Checks if this brokerage supports the specified symbol
        /// </summary>
        /// <param name="symbol">The symbol</param>
        /// <returns>returns true if brokerage supports the specified symbol; otherwise false</returns>
        protected virtual bool CanSubscribe(Symbol symbol)
        {
            return !symbol.Value.Contains("UNIVERSE") &&
                   SupportedSecurityTypes.Contains(symbol.SecurityType) &&
                   symbol.ID.Market == MarketName &&
                   _symbolMapper.IsKnownLeanSymbol(symbol);
        }

        /// <summary>
        /// Get's the supported security type by the brokerage
        /// </summary>
        protected virtual SecurityType GetSupportedSecurityType()
        {
            return SecurityType.Crypto;
        }

        /// <summary>
        /// Every product this instance carries. One entry for the single-product brokerages; the
        /// first entry is <see cref="GetSupportedSecurityType"/> and is what code that has no
        /// product in hand (symbol weights) falls back to.
        /// </summary>
        protected virtual IReadOnlyCollection<SecurityType> SupportedSecurityTypes => new[] { GetSupportedSecurityType() };

        #endregion IDataQueueHandler

        /// <summary>
        /// Performs application-defined tasks associated with freeing, releasing, or resetting unmanaged resources.
        /// </summary>
        public override void Dispose()
        {
            _disposed = true;
            InvalidatePrivateOrderStream("disposed");

            _keepAliveTimer.DisposeSafely();
            _accountPollTimer.DisposeSafely();
            _reconnectTimer.DisposeSafely();
            if (_apiClientLazy?.IsValueCreated == true)
            {
                ApiClient.DisposeSafely();
            }
            lock (_publicApiClientLock)
            {
                _publicApiClient.DisposeSafely();
                _publicApiClient = null;
            }
            _webSocketRateLimiter.DisposeSafely();
            if (SubscriptionManagers != null)
            {
                foreach (var subscriptionManager in SubscriptionManagers.Values.Distinct())
                {
                    subscriptionManager.DisposeSafely();
                }
            }
            _webApiRateLimiter.DisposeSafely();
        }

        /// <summary>
        /// Not used
        /// </summary>
        protected override bool Subscribe(IEnumerable<Symbol> symbols)
        {
            // NOP
            return true;
        }

        /// <summary>
        /// Initialize the instance of this class
        /// </summary>
        /// <param name="dataWsUrl">The web socket base url</param>
        /// <param name="orderWsUrl">The order web socket base url</param>
        /// <param name="restApiUrl">The rest api url</param>
        /// <param name="apiKey">api key</param>
        /// <param name="apiSecret">api secret</param>
        /// <param name="algorithm">the algorithm instance is required to retrieve account type</param>
        /// <param name="aggregator">the aggregator for consolidating ticks</param>
        /// <param name="job">The live job packet</param>
        /// <param name="marketName">market name</param>
        protected void Initialize(string dataWsUrl, string orderWsUrl, string restApiUrl, string apiKey, string apiSecret,
            IAlgorithm algorithm, IDataAggregator aggregator, LiveNodePacket job, string marketName)
        {
            if (IsInitialized)
            {
                return;
            }
            if (marketName.Equals(Market.BinanceUS) && restApiUrl.Contains("testnet.binance.vision"))
            {
                throw new InvalidOperationException("Binance.US doesn't support SPOT Testnet trading.");
            }

            // ValidateSubscription();

            _webApiRateLimiter = GetRateLimiter(job?.DeploymentTarget ?? DeploymentTarget.LocalPlatform);
            // (HttpClient)null, not bare null: the IRestClient overload still exists but is deprecated,
            // and a bare null is ambiguous between the two. Binance builds its own REST calls, so
            // either overload would do nothing here - pinning to HttpClient avoids the deprecated path.
            base.Initialize(orderWsUrl, CreateWebSocket(), (System.Net.Http.HttpClient)null, apiKey, apiSecret);
            _job = job;
            _algorithm = algorithm;
            _aggregator = aggregator;
            _restApiUrl = restApiUrl;
            _webSocketBaseUrl = orderWsUrl;
            _messageHandler = new BrokerageConcurrentMessageHandler<WebSocketMessage>(OnUserMessage, ConcurrencyEnabled);
            _symbolMapper = new(marketName);
            MarketName = marketName;

            var maximumWebSocketConnections = Config.GetInt("binance-maximum-websocket-connections");
            var symbolWeights = maximumWebSocketConnections > 0 ? FetchSymbolWeights(restApiUrl) : null;

            SubscriptionManagers = CreateSubscriptionManager(
                dataWsUrl,
                maximumWebSocketConnections,
                symbolWeights,
                MaximumSymbolsPerConnection,
                securityType => message => OnDataMessage(message, securityType));

            // can be null, if BinanceBrokerage is used as DataQueueHandler only
            if (_algorithm != null)
            {
                // Binance rest api endpoint is different for sport and margin trading
                // we need to delay initialization of rest api client until Algorithm is initialized
                // and user brokerage choise is actually applied
                _apiClientLazy = new Lazy<BinanceBaseRestApiClient>(() =>
                {
                    // Determine the connection mode in lazy mode because the algorithm has been initialized, and use the correct account type from the brokerage model.
                    _connectionMode = DetermineConnectionMode(dataWsUrl, orderWsUrl, _algorithm?.BrokerageModel.AccountType);
                    var apiClient = GetApiClient(_symbolMapper, _algorithm?.Portfolio, restApiUrl, apiKey, apiSecret, _webApiRateLimiter);

                    apiClient.OrderSubmit += (s, e) => OnOrderSubmit(e);
                    apiClient.OrderStatusChanged += (s, e) => OnOrderEvent(e);
                    apiClient.Message += (s, e) => OnMessage(e);

                    // once we know the api endpoint we can subscribe to user data stream
                    if (_connectionMode != BinanceConnectionMode.WsApiSignature)
                    {
                        if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
                        {
                            // https://developers.binance.com/docs/margin_trading/trade-data-stream#description
                            _keepAliveTimer.Interval = 23.5 * 60 * 60 * 1000; // Margin account listen keys are valid for 24 hours, same as spot trading
                        }
                        ListenKey = apiClient.CreateListenKey();
                        _keepAliveTimer.Elapsed += (s, e) =>
                        {
                            var keepAliveSucceeded = false;
                            try
                            {
                                keepAliveSucceeded = apiClient.SessionKeepAlive();
                            }
                            catch (Exception ex)
                            {
                                Log.Error($"BinanceBrokerage._keepAliveTimer: {MarketName} SessionKeepAlive threw: {ex.Message}");
                            }

                            if (keepAliveSucceeded)
                            {
                                if (ListenKeyChannel != null)
                                {
                                    // The only periodic liveness probe this venue has: the user stream
                                    // pushes nothing while the account is quiet, so silence there is not
                                    // death. The adjudicator's threshold for a channel is 2x its timer,
                                    // which is why the channel name has to follow the mode's interval.
                                    BrokerageDataService.Instance.RecordChannelHeartbeat(MarketName, ListenKeyChannel);
                                }
                            }
                            else if (_connectionMode == BinanceConnectionMode.StandardListenKey)
                            {
                                InvalidatePrivateOrderStream("listenKey keep-alive failed", clearListenKey: true);
                                OnListenKeyExpired();
                                return;
                            }
                            else if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
                            {
                                InvalidatePrivateOrderStream("cross-margin listenToken keep-alive failed", clearListenKey: true);
                                return;
                            }

                            // Use for BinanceCrossMargin because it uses the same endpoint as spot trading but still requires a listen key for user data stream
                            if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
                            {
                                // SessionKeepAlive() calls CreateListenKey() which produces a fresh token stored in apiClient.SessionId.
                                // Sync ListenKey so that any subsequent WebSocket.Open sends the current valid token.
                                ListenKey = apiClient.SessionId;
                                if (string.IsNullOrEmpty(ListenKey))
                                {
                                    InvalidatePrivateOrderStream("cross-margin listenToken refresh returned empty token", clearListenKey: true);
                                }
                                else
                                {
                                    SendTrackedUserStreamSubscribe(
                                        new Messages.SubscribeListenToken(ListenKey),
                                        "refreshing userDataStream.subscribe.listenToken",
                                        resetReadiness: false);
                                }
                            }
                        };
                    }

                    Connect(apiClient.SessionId ?? ListenKey);

                    // Every mode, WsApiSignature included: this is the one probe that does not
                    // depend on how the private stream authenticates.
                    _accountPollTimer = new Timer { Interval = AccountPollIntervalMs, AutoReset = true };
                    _accountPollTimer.Elapsed += (s, e) => SweepAccountWithMargin(apiClient);
                    _accountPollTimer.Start();

                    return apiClient;
                });
            }

            // User data streams will close after 60 minutes. It's recommended to send a ping about every 30 minutes.
            // Source: https://github.com/binance-exchange/binance-official-api-docs/blob/master/user-data-stream.md#pingkeep-alive-a-listenkey
            _keepAliveTimer = new Timer
            {
                // 30 minutes
                Interval = 30 * 60 * 1000
            };

            WebSocket.Open += OnPrivateWebSocketOpen;
            WebSocket.Error += OnPrivateWebSocketError;
            WebSocket.Closed += OnPrivateWebSocketClosed;

            // A single connection to stream.binance.com is only valid for 24 hours; expect to be disconnected at the 24 hour mark
            // Source: https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#general-wss-information
            _reconnectTimer = new Timer
            {
                // 23.5 hours
                Interval = 23.5 * 60 * 60 * 1000
            };
            _reconnectTimer.Elapsed += (s, e) =>
            {
                Log.Trace("Daily websocket restart: disconnect");
                Disconnect();

                Log.Trace("Daily websocket restart: connect");
                Connect();
            };
        }

        /// <summary>
        /// Determines the WebSocket connection mode based on the provided URLs and account type.
        /// </summary>
        /// <param name="dataWsUrl">The WebSocket URL used for market data streaming.</param>
        /// <param name="orderWsUrl">The WebSocket URL used for order management.</param>
        /// <param name="accountType">The brokerage account type, or null if unavailable.</param>
        /// <returns>The <see cref="BinanceConnectionMode"/> that matches the given configuration.</returns>
        internal static BinanceConnectionMode DetermineConnectionMode(string dataWsUrl, string orderWsUrl, AccountType? accountType)
        {
            if (!string.IsNullOrEmpty(orderWsUrl) &&
                !dataWsUrl.Equals(orderWsUrl, StringComparison.OrdinalIgnoreCase))
            {
                return accountType == AccountType.Margin
                    ? BinanceConnectionMode.CrossMarginToken
                    : BinanceConnectionMode.WsApiSignature;
            }

            return BinanceConnectionMode.StandardListenKey;
        }

        /// <summary>
        /// Get's the appropiate API client to use
        /// </summary>
        protected virtual BinanceBaseRestApiClient GetApiClient(ISymbolMapper symbolMapper, ISecurityProvider securityProvider,
            string restApiUrl, string apiKey, string apiSecret, RateGate rateGate)
        {
            restApiUrl ??= Config.Get("binance-api-url", "https://api.binance.com");
            if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
            {
                return new BinanceCrossMarginRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, rateGate);
            }
            return MarketName == Market.BinanceUS
                ? new BinanceSpotRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, rateGate)
                : new BinanceGlobalSpotRestApiClient(symbolMapper, securityProvider, apiKey, apiSecret, restApiUrl, rateGate);
        }

        private static bool IsUsdmFuturesWebSocketHost(string host)
        {
            if (string.IsNullOrWhiteSpace(host))
            {
                return false;
            }

            return host.StartsWith("fstream.", StringComparison.OrdinalIgnoreCase) ||
                host.StartsWith("demo-fstream.", StringComparison.OrdinalIgnoreCase) ||
                host.Equals("stream.binancefuture.com", StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Normalizes a Binance Spot market-data WebSocket URL from raw stream (<c>/ws</c>) to combined
        /// stream (<c>/stream</c>) so Spot partial depth payloads carry their <c>"stream"</c> wrapper
        /// (Spot <c>@depth20@100ms</c> omits <c>"s"</c> in the raw payload).
        /// Leaves <c>/stream</c>, non-root paths (<c>/pm/ws</c>, <c>/private/ws</c>, <c>/public/ws</c>,
        /// <c>/market/ws</c>), and futures hosts (<c>fstream.*</c>, <c>demo-fstream.*</c>,
        /// <c>stream.binancefuture.com</c>, <c>dstream.*</c>) unchanged.
        /// </summary>
        internal static string NormalizeSpotMarketDataWsUrl(string url)
        {
            if (string.IsNullOrWhiteSpace(url))
            {
                return url;
            }

            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri))
            {
                return url;
            }

            if (IsUsdmFuturesWebSocketHost(uri.Host) ||
                uri.Host.StartsWith("dstream.", StringComparison.OrdinalIgnoreCase))
            {
                return url;
            }

            var path = uri.AbsolutePath.TrimEnd('/');
            if (!string.Equals(path, "/ws", StringComparison.OrdinalIgnoreCase))
            {
                return url;
            }

            var trimmed = url.TrimEnd('/');
            if (trimmed.EndsWith("/ws", StringComparison.OrdinalIgnoreCase))
            {
                return trimmed.Substring(0, trimmed.Length - 3) + "/stream";
            }

            return url;
        }

        /// <summary>
        /// Normalizes a Binance USD-M Futures WebSocket URL to the required split stream category
        /// (<c>market</c> for <c>aggTrade</c>/<c>markPrice</c>, <c>public</c> for <c>bookTicker</c>/<c>depth</c>).
        /// Binance USD-M Futures silently drops <c>aggTrade</c> and <c>markPrice</c> on the legacy root
        /// <c>/ws</c> endpoint, so USD-M Futures host paths (<c></c>, <c>/ws</c>, <c>/stream</c>,
        /// <c>/private/ws</c>, <c>/public/ws</c>, <c>/market/ws</c>) and <c>/private/ws</c> / <c>/private/stream</c>
        /// path suffixes are rewritten to <c>/{streamCategory}/ws</c> (or <c>/stream</c>) with query preserved
        /// and trailing slashes stripped.
        /// </summary>
        internal static string NormalizeFuturesMarketDataWsUrl(string url, string streamCategory)
        {
            if (string.IsNullOrWhiteSpace(url) || string.IsNullOrWhiteSpace(streamCategory))
            {
                return url;
            }

            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri))
            {
                return url;
            }

            var category = streamCategory.Trim('/');
            if (string.IsNullOrEmpty(category))
            {
                return url;
            }

            var path = uri.AbsolutePath.TrimEnd('/');
            if (path.EndsWith("/private/ws", StringComparison.OrdinalIgnoreCase))
            {
                var prefix = path.Substring(0, path.Length - "/private/ws".Length);
                return $"{uri.GetLeftPart(UriPartial.Authority)}{prefix}/{category}/ws{uri.Query}";
            }

            if (path.EndsWith("/private/stream", StringComparison.OrdinalIgnoreCase))
            {
                var prefix = path.Substring(0, path.Length - "/private/stream".Length);
                return $"{uri.GetLeftPart(UriPartial.Authority)}{prefix}/{category}/stream{uri.Query}";
            }

            if (!IsUsdmFuturesWebSocketHost(uri.Host))
            {
                return url;
            }

            string suffix;
            if (string.IsNullOrEmpty(path) ||
                string.Equals(path, "/ws", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(path, "/market/ws", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(path, "/public/ws", StringComparison.OrdinalIgnoreCase))
            {
                suffix = "ws";
            }
            else if (string.Equals(path, "/stream", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(path, "/market/stream", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(path, "/public/stream", StringComparison.OrdinalIgnoreCase))
            {
                suffix = "stream";
            }
            else
            {
                return url;
            }

            return $"{uri.GetLeftPart(UriPartial.Authority)}/{category}/{suffix}{uri.Query}";
        }

        /// <summary>
        /// Creates the subscription manager used for market data WebSocket connections.
        /// Override in derived brokerages to supply a specialised manager. The hook receives
        /// every collaborator the manager may need so the base class can keep its members private.
        /// </summary>
        private protected virtual Dictionary<TickType, DataQueueHandlerSubscriptionManager> CreateSubscriptionManager(
            string dataWsUrl,
            int maximumWebSocketConnections,
            Dictionary<Symbol, int> symbolWeights,
            int maximumSymbolsPerConnection,
            Func<SecurityType, Action<WebSocketMessage>> onDataMessageFor)
        {
            var wsUrl = GetSupportedSecurityType() == SecurityType.Crypto
                ? NormalizeSpotMarketDataWsUrl(dataWsUrl)
                : dataWsUrl;

            var manager = new BrokerageMultiWebSocketSubscriptionManager(
                wsUrl,
                maximumSymbolsPerConnection,
                maximumWebSocketConnections,
                symbolWeights,
                () => new BinanceWebSocketWrapper(null),
                Subscribe,
                Unsubscribe,
                onDataMessageFor(GetSupportedSecurityType()),
                new TimeSpan(23, 45, 0));

            return new()
            {
                [TickType.Trade] = manager,
                [TickType.Quote] = manager
            };
        }

        /// <summary>
        /// Subscribes to the requested symbol (using an individual streaming channel)
        /// </summary>
        /// <param name="webSocket">The websocket instance</param>
        /// <param name="symbol">The symbol to subscribe</param>
        private bool Subscribe(IWebSocket webSocket, Symbol symbol)
        {
            return Send(webSocket, symbol, (brokerageSymbol, requestId) => new Messages.TradeAndQuoteChannelSubscribeRequest(requestId, brokerageSymbol, TradeChannelName));
        }

        /// <summary>
        /// Ends current subscription
        /// </summary>
        /// <param name="webSocket">The websocket instance</param>
        /// <param name="symbol">The symbol to unsubscribe</param>
        private bool Unsubscribe(IWebSocket webSocket, Symbol symbol)
        {
            return Send(webSocket, symbol, (brokerageSymbol, requestId) => new Messages.TradeAndQuoteChannelUnsubscribeRequest(requestId, brokerageSymbol, TradeChannelName));
        }

        /// <summary>
        /// Returns a rate limiter configured based on the deployment target.
        /// </summary>
        /// <param name="deploymentTarget">The deployment target.</param>
        /// <returns>A RateGate instance with the appropriate limits.</returns>
        protected virtual RateGate GetRateLimiter(DeploymentTarget deploymentTarget)
        {
            // Lower limits for CloudPlatform since all deployments share one IP
            var maxRequests = deploymentTarget == DeploymentTarget.CloudPlatform ? 33 : 100;
            return new RateGate(maxRequests, TimeSpan.FromSeconds(10));
        }

        private protected bool Send(IWebSocket webSocket, Symbol symbol, Func<string, long, Messages.BaseChannelRequest> requestMsg)
        {
            var brokerageSymbol = _symbolMapper.GetBrokerageSymbol(symbol);
            var json = requestMsg(brokerageSymbol, GetNextRequestId()).ToJson();

            if (Log.DebuggingEnabled)
            {
                Log.Debug("BinanceBrokerage.Send(): " + json);
            }

            _webSocketRateLimiter.WaitToProceed();
            webSocket.Send(json);
            return true;
        }

        private long GetNextRequestId()
        {
            return Interlocked.Increment(ref _lastRequestId);
        }

        /// <summary>
        /// Event invocator for the OrderFilled event
        /// </summary>
        /// <param name="e">The OrderEvent</param>
        private void OnOrderSubmit(BinanceOrderSubmitEventArgs e)
        {
            var brokerId = new List<string> { e.BrokerId };
            var order = e.Order;

            OnOrderIdChangedEvent(new BrokerageOrderIdChangedEvent { BrokerId = brokerId, OrderId = order.Id });
        }

        /// <summary>
        /// Returns the weights for each symbol (the weight value is the count of trades in the last 24 hours)
        /// </summary>
        private Dictionary<Symbol, int> FetchSymbolWeights(string restApiUrl)
        {
            try
            {
                var restClient = GetApiClient(_symbolMapper, null, restApiUrl, null, null, _webApiRateLimiter);
                var symbolAndTradeCount = restClient.GetTickerPriceChangeStatistics();

                var result = new Dictionary<Symbol, int>();
                foreach (var s in symbolAndTradeCount)
                {
                    try
                    {
                        result[_symbolMapper.GetLeanSymbol(s.Symbol, GetSupportedSecurityType(), MarketName)] = s.Count;
                    }
                    catch
                    {
                        // will ignore symbols we do not support
                    }
                }

                Log.Trace($"BinanceBrokerage.FetchSymbolWeights(): returning weights for '{result.Count}' symbols");
                return result;
            }
            catch (Exception exception)
            {
                Log.Error(exception);
                throw;
            }
        }

        private void OnPrivateWebSocketOpen(object sender, EventArgs e)
        {
            // A new transport connection is new evidence: invalidate prior session state and
            // increment OrderStreamRevision so CompositeBrokerage never treats a reconnect as
            // an uninterrupted session.
            InvalidatePrivateOrderStream("private user data websocket opened");

            if (IsDataQueueHandlerOnly || _disposed)
            {
                return;
            }

            // The socket just opened on a fresh listen key — that is a probe result too, and it
            // is the first one: without it the channel looks dead until the first keep-alive fires.
            // Null in WsApiSignature mode, where there is no listen key to probe: see ListenKeyChannel.
            if (ListenKeyChannel != null)
            {
                BrokerageDataService.Instance.RecordChannelHeartbeat(MarketName, ListenKeyChannel);
            }

            _keepAliveTimer?.Start();

            if (_connectionMode == BinanceConnectionMode.CrossMarginToken)
            {
                if (string.IsNullOrEmpty(ListenKey))
                {
                    UpdateOrderStreamStatus("cross-margin listenToken missing on websocket open");
                    return;
                }

                SendTrackedUserStreamSubscribe(
                    new Messages.SubscribeListenToken(ListenKey),
                    "awaiting userDataStream.subscribe.listenToken confirmation");
            }
            else if (_connectionMode == BinanceConnectionMode.WsApiSignature)
            {
                SendTrackedUserStreamSubscribe(
                    new Messages.SubscribeSignature(ApiKey, ApiSecret),
                    "awaiting userDataStream.subscribe.signature confirmation");
            }
            else
            {
                // StandardListenKey (Futures, Portfolio Margin, US, classic Spot):
                // The listenKey obtained via authenticated REST is embedded in the WS URL itself;
                // once the socket opens with a valid listenKey, the private stream is ready.
                if (string.IsNullOrEmpty(ListenKey))
                {
                    UpdateOrderStreamStatus("listenKey missing on websocket open");
                    return;
                }

                if (WebSocket?.IsOpen == true)
                {
                    MarkPrivateOrderStreamReady("listenKey private user data stream opened");
                }
                else
                {
                    UpdateOrderStreamStatus("private user data websocket is not open");
                }
            }
        }

        private void OnPrivateWebSocketError(object sender, WebSocketError e)
        {
            var reason = string.IsNullOrWhiteSpace(e?.Message)
                ? "private user data websocket error"
                : $"private user data websocket error: {e.Message}";
            InvalidatePrivateOrderStream(reason);
        }

        private void OnPrivateWebSocketClosed(object sender, WebSocketCloseData e)
        {
            var reason = string.IsNullOrWhiteSpace(e?.Reason)
                ? "private user data websocket closed"
                : $"private user data websocket closed: {e.Reason}";
            InvalidatePrivateOrderStream(reason);

            if (_apiClientLazy?.IsValueCreated == true)
            {
                try
                {
                    ApiClient.StopSession();
                }
                catch (Exception ex)
                {
                    Log.Error($"BinanceBrokerage.OnPrivateWebSocketClosed(): {MarketName} StopSession failed: {ex.Message}");
                }

                if (_connectionMode == BinanceConnectionMode.StandardListenKey && string.IsNullOrEmpty(ApiClient.SessionId))
                {
                    _listenKey = null;
                }
            }

            _keepAliveTimer?.Stop();
        }

        private void SendTrackedUserStreamSubscribe(Messages.BaseSubscribe subscribeRequest, string waitingReason, bool resetReadiness = true)
        {
            lock (_orderStreamStatusLock)
            {
                if (resetReadiness)
                {
                    _privateStreamReady = false;
                }
                _pendingUserStreamSubscribeId = subscribeRequest.Id;
                _subscribeAckTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                _orderStreamStatusUpdatedUtc = DateTime.UtcNow;
                _orderStreamStatusReason = waitingReason;
            }

            RecordPrivateSession(waitingReason);

            try
            {
                WebSocket.Send(subscribeRequest.ToJson());
            }
            catch (Exception ex)
            {
                InvalidatePrivateOrderStream($"failed to send userDataStream subscribe: {ex.Message}");
                throw;
            }
        }

        internal void MarkPrivateOrderStreamReady(string reason, string expectedPendingId = null)
        {
            TaskCompletionSource<bool> tcsToComplete = null;
            bool becameReady;

            lock (_orderStreamStatusLock)
            {
                if (IsDataQueueHandlerOnly || _disposed || WebSocket?.IsOpen != true)
                {
                    return;
                }

                if (expectedPendingId != null &&
                    !string.Equals(_pendingUserStreamSubscribeId, expectedPendingId, StringComparison.Ordinal))
                {
                    return;
                }

                becameReady = !_privateStreamReady;
                _privateStreamReady = true;
                if (expectedPendingId != null)
                {
                    _pendingUserStreamSubscribeId = null;
                }
                _orderStreamStatusUpdatedUtc = DateTime.UtcNow;
                _orderStreamStatusReason = reason;
                tcsToComplete = _subscribeAckTcs;
            }

            tcsToComplete?.TrySetResult(true);

            if (becameReady)
            {
                Log.Trace($"BinanceBrokerage: {MarketName} private order stream Ready (revision {OrderStreamRevision}): {reason}");
            }
            RecordPrivateSession(reason);
        }

        internal void InvalidatePrivateOrderStream(string reason, bool clearListenKey = false)
        {
            TaskCompletionSource<bool> tcsToCancel;
            bool wasReady;
            long revision;

            lock (_orderStreamStatusLock)
            {
                wasReady = _privateStreamReady;
                _privateStreamReady = false;
                _pendingUserStreamSubscribeId = null;
                if (clearListenKey)
                {
                    _listenKey = null;
                }
                revision = Interlocked.Increment(ref _orderStreamRevision);
                _orderStreamStatusUpdatedUtc = DateTime.UtcNow;
                _orderStreamStatusReason = reason;
                tcsToCancel = _subscribeAckTcs;
                _subscribeAckTcs = null;
            }

            tcsToCancel?.TrySetResult(false);

            if (!IsDataQueueHandlerOnly)
            {
                if (wasReady)
                {
                    Log.Trace($"BinanceBrokerage: {MarketName} private order stream invalidated (revision {revision}): {reason}");
                }
                RecordPrivateSession(reason);
            }
        }

        private void UpdateOrderStreamStatus(string reason)
        {
            lock (_orderStreamStatusLock)
            {
                _orderStreamStatusUpdatedUtc = DateTime.UtcNow;
                _orderStreamStatusReason = reason;
            }

            RecordPrivateSession(reason);
        }

        private void RecordPrivateSession(string reason)
        {
            if (IsDataQueueHandlerOnly || string.IsNullOrEmpty(MarketName))
            {
                return;
            }

            var isReady = OrderStreamReadiness == PrivateOrderStreamReadiness.Ready;
            var channel = _connectionMode switch
            {
                BinanceConnectionMode.WsApiSignature => "userDataStream.subscribe.signature",
                BinanceConnectionMode.CrossMarginToken => "userDataStream.subscribe.listenToken",
                _ => "userDataStream.listenKey"
            };
            var subscribedChannels = isReady ? new[] { channel } : Array.Empty<string>();
            var observedUtc = OrderStreamStatusUpdatedUtc ?? DateTime.UtcNow;

            BrokerageDataService.Instance.RecordPrivateSession(
                MarketName,
                new BrokerageDataService.PrivateSessionStatus(
                    observedUtc,
                    WebSocket?.IsOpen == true,
                    isReady,
                    subscribedChannels,
                    isReady,
                    _lastUserMessageUtc,
                    reason));
        }

        /// <summary>
        /// Force reconnect websocket
        /// </summary>
        private void Connect(string sessionId)
        {
            Log.Trace("BinanceBrokerage.Connect(): Connecting...");

            _reconnectTimer?.Start();

            var url = _connectionMode == BinanceConnectionMode.StandardListenKey
                ? $"{_webSocketBaseUrl}/{sessionId}"
                : _webSocketBaseUrl;
            WebSocket.Initialize(url);

            ConnectSync();

            if (!IsDataQueueHandlerOnly &&
                (_connectionMode == BinanceConnectionMode.WsApiSignature ||
                 _connectionMode == BinanceConnectionMode.CrossMarginToken))
            {
                Task<bool> ackTask;
                lock (_orderStreamStatusLock)
                {
                    ackTask = _subscribeAckTcs?.Task;
                }

                if (ackTask != null && !_privateStreamReady)
                {
                    var settled = ackTask.Wait(PrivateSubscribeAckTimeout);
                    if (!settled || !_privateStreamReady)
                    {
                        var reason = OrderStreamStatusReason;
                        Log.Error($"BinanceBrokerage.Connect(): {MarketName} private userDataStream subscribe was not confirmed " +
                                  $"within {PrivateSubscribeAckTimeout.TotalSeconds:0.#}s (reason: {reason}); order stream stays NotReady.");
                    }
                }
            }
        }

        private class ModulesReadLicenseRead : Api.RestResponse
        {
            [JsonProperty(PropertyName = "license")]
            public string License;
            [JsonProperty(PropertyName = "organizationId")]
            public string OrganizationId;
        }

        /// <summary>
        /// Validate the user of this project has permission to be using it via our web API.
        /// </summary>
        private static void ValidateSubscription()
        {
            try
            {
                const int productId = 176;
                var userId = Globals.UserId;
                var token = Globals.UserToken;
                var organizationId = Globals.OrganizationID;
                // Verify we can authenticate with this user and token
                var api = new ApiConnection(userId, token);
                if (!api.Connected)
                {
                    throw new ArgumentException("Invalid api user id or token, cannot authenticate subscription.");
                }
                // Compile the information we want to send when validating
                var information = new Dictionary<string, object>()
                {
                    {"productId", productId},
                    {"machineName", Environment.MachineName},
                    {"userName", Environment.UserName},
                    {"domainName", Environment.UserDomainName},
                    {"os", Environment.OSVersion}
                };
                // IP and Mac Address Information
                try
                {
                    var interfaceDictionary = new List<Dictionary<string, object>>();
                    foreach (var nic in NetworkInterface.GetAllNetworkInterfaces().Where(nic => nic.OperationalStatus == OperationalStatus.Up))
                    {
                        var interfaceInformation = new Dictionary<string, object>();
                        // Get UnicastAddresses
                        var addresses = nic.GetIPProperties().UnicastAddresses
                            .Select(uniAddress => uniAddress.Address)
                            .Where(address => !IPAddress.IsLoopback(address)).Select(x => x.ToString());
                        // If this interface has non-loopback addresses, we will include it
                        if (!addresses.IsNullOrEmpty())
                        {
                            interfaceInformation.Add("unicastAddresses", addresses);
                            // Get MAC address
                            interfaceInformation.Add("MAC", nic.GetPhysicalAddress().ToString());
                            // Add Interface name
                            interfaceInformation.Add("name", nic.Name);
                            // Add these to our dictionary
                            interfaceDictionary.Add(interfaceInformation);
                        }
                    }
                    information.Add("networkInterfaces", interfaceDictionary);
                }
                catch (Exception)
                {
                    // NOP, not necessary to crash if fails to extract and add this information
                }
                // Include our OrganizationId is specified
                if (!string.IsNullOrEmpty(organizationId))
                {
                    information.Add("organizationId", organizationId);
                }
                var request = new RestRequest("modules/license/read", Method.POST) { RequestFormat = DataFormat.Json };
                request.AddParameter("application/json", JsonConvert.SerializeObject(information), ParameterType.RequestBody);
                api.TryRequest(request, out ModulesReadLicenseRead result);
                if (!result.Success)
                {
                    throw new InvalidOperationException($"Request for subscriptions from web failed, Response Errors : {string.Join(',', result.Errors)}");
                }

                var encryptedData = result.License;
                // Decrypt the data we received
                DateTime? expirationDate = null;
                long? stamp = null;
                bool? isValid = null;
                if (encryptedData != null)
                {
                    // Fetch the org id from the response if we are null, we need it to generate our validation key
                    if (string.IsNullOrEmpty(organizationId))
                    {
                        organizationId = result.OrganizationId;
                    }
                    // Create our combination key
                    var password = $"{token}-{organizationId}";
                    var key = SHA256.HashData(Encoding.UTF8.GetBytes(password));
                    // Split the data
                    var info = encryptedData.Split("::");
                    var buffer = Convert.FromBase64String(info[0]);
                    var iv = Convert.FromBase64String(info[1]);
                    // Decrypt our information
                    using var aes = new AesManaged();
                    var decryptor = aes.CreateDecryptor(key, iv);
                    using var memoryStream = new MemoryStream(buffer);
                    using var cryptoStream = new CryptoStream(memoryStream, decryptor, CryptoStreamMode.Read);
                    using var streamReader = new StreamReader(cryptoStream);
                    var decryptedData = streamReader.ReadToEnd();
                    if (!decryptedData.IsNullOrEmpty())
                    {
                        var jsonInfo = JsonConvert.DeserializeObject<JObject>(decryptedData);
                        expirationDate = jsonInfo["expiration"]?.Value<DateTime>();
                        isValid = jsonInfo["isValid"]?.Value<bool>();
                        stamp = jsonInfo["stamped"]?.Value<int>();
                    }
                }
                // Validate our conditions
                if (!expirationDate.HasValue || !isValid.HasValue || !stamp.HasValue)
                {
                    throw new InvalidOperationException("Failed to validate subscription.");
                }

                var nowUtc = DateTime.UtcNow;
                var timeSpan = nowUtc - Time.UnixTimeStampToDateTime(stamp.Value);
                if (timeSpan > TimeSpan.FromHours(12))
                {
                    throw new InvalidOperationException("Invalid API response.");
                }
                if (!isValid.Value)
                {
                    throw new ArgumentException($"Your subscription is not valid, please check your product subscriptions on our website.");
                }
                if (expirationDate < nowUtc)
                {
                    throw new ArgumentException($"Your subscription expired {expirationDate}, please renew in order to use this product.");
                }
            }
            catch (Exception e)
            {
                Log.Error($"ValidateSubscription(): Failed during validation, shutting down. Error : {e.Message}");
                Environment.Exit(1);
            }
        }
    }
}