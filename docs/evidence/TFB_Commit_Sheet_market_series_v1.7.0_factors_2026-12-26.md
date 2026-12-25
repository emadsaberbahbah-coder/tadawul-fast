# Commit sheet: archive_market_series 1.7.0 [FACTORS], 26 December 2026

**One sentence.** Thirteen more daily series are collected, and nothing reads them yet.

## Why

On 25 December the owner asked that bond yields, interest rates, energy, AI companies, gold and metals, commodities,
futures, options, unemployment, inflation, growth, elections and crypto be taken into account, and that whatever is
missing be added. The market series held yields, oil, gold, the dollar, index futures and the volatility family. They
held no other metal, no gas, no grain, no broad commodity measure, nothing on AI or semiconductors and no coin.

## What is added

| Id | Symbol | Series |
|---|---|---|
| 63 | SI=F | Silver, front month |
| 64 | HG=F | Copper, front month |
| 65 | NG=F | Natural gas, front month |
| 66, 67, 68 | ZW=F, ZC=F, ZS=F | Wheat, corn, soybeans, front month (US cents a bushel) |
| 69 | DBC | A fund of the broad commodity market |
| 121 | SHY | US Treasuries of 1 to 3 years |
| 122 | TIP | Inflation-protected US Treasuries |
| 130 | SMH | Semiconductors |
| 131 | AIQ | AI and technology |
| 140, 141 | BTC-USD, ETH-USD | Bitcoin, Ethereum (UTC days, seven a week) |

Two new kinds: "Theme ETF (USD)" and "Crypto (USD)". A series that cannot be read fails alone, as before.

The 2-year yield itself is left out: no symbol for it could be checked from the build session. SHY and TIP beside IEF
show the short end and what the market pays for inflation.

## What does not change

No view, page, decision, gate, count, schedule, workflow file or switch. The 82 older series keep their numbers.

## Order

It stands on the dating correction (1.6.2): silver, copper, gas and grains are stamped at midnight in New York, so
without it their summer days would stand one day early too.

Tests: the pinned numbers, kinds and sectors of all 95 series, and a coin's week of seven UTC days with its open day
left out. Rollback: git revert; the partitions of the new numbers stay and are read by nothing.
