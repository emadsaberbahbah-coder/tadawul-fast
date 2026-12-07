# Commit sheet: universe_maintenance 1.2.0 + workflow 1.2.0: other markets in dollars, and weak names out

Date: Tue 8 Dec 2026, early morning, Riyadh.

Owner's message (01:12, in Arabic): go ahead with adding the other markets traded in dollars, for diversification
and a better return. The system should add the best missing symbols automatically, remove incomplete or poor ones
automatically, and improve on these ideas where it can.

## Measured first (read-only, 8 Dec)

**A rule that rotates between whole market funds is not supported, so it is not built.** The test used 13
US-listed funds in dollars:

- SPY;
- Europe: VGK, EZU and EWG;
- Japan (EWJ), China (MCHI), India (EPI) and Saudi Arabia (KSA);
- Australia (EWA), Canada (EWC), Mexico (EWW), Brazil (EWZ), Argentina (ARGT) and Qatar (QAT).

Weekly closes ran from Nov 2024 to 4 Dec 2026, and every rule was computed inside BigQuery with 0.1 % per switch.

| Rule, 95 weeks to 30 Nov 2026 | Total | Since 5 Jan 2026 | Since 7 Sep 2026 |
|---|---|---|---|
| SPY only | +23.6 % | +7.4 % | -5.2 % |
| All 13, equal weight | +20.8 % | -0.1 % | -7.5 % |
| Funds above their 20-week average with a positive 13-week return | +18.2 % | -1.3 % | -7.6 % |
| Top 3 by 13-week return, positive only (65 switches) | +13.0 % | -4.2 % | -10.1 % |
| 70 % SPY + 30 % top 3 | +21.0 % | +4.2 % | -6.5 % |

In dollars, the other markets did not beat the US over the two years, and they fell harder in the autumn fall.

A market that reads "calm" in its own currency is not calm for a dollar account. Over 20 sessions to 4 Dec,
STOXX 600 rose 1.3 % in euros while VGK lost 2.5 % in dollars.

**Single stocks are where the engine's foreign record is good.** Engine buy calls over one month, with small samples
and in local currency:

| Market | Calls | Names | Average return | Index |
|---|---|---|---|---|
| Europe | 26 | 13 | +3.2 % | +0.2 % |
| Hong Kong | 73 | 17 | +3.5 % | -2.1 % |

The account reaches these companies through their US dollar lines.

**The universe was not adding them.**

- The weekly additions have found nothing since 29 Nov ("added: none").
- 75 of the 81 largest foreign companies already trade on Global_Markets through their US dollar line.
- Four of the six missing ones (HSBC, Unilever, RELX, Lloyds) are refused as "same company" only because their
  London line is on the page. The Daily Plan cannot fund a London line.
- The other two are TEVA, which stays out under the owner's policy, and POSCO, which goes through the foreign-issuer
  filter.

**Weak names never left.** Of the 4,933 US rows:

| Weak name | Rows |
|---|---|
| Under USD 1 | 401 |
| Worth under USD 50 million | 779 |
| Blank-check (SPAC) name, e.g. "Archimedes Tech SPAC Partners II Co" | 16 |
| Any of the three | 873 |

No holding is among them.

## What

**`scripts/universe_maintenance.py` 1.2.0** adds two lanes. With both off, the code is v1.1.0 exactly.

**6. USD LINE (`TFB_UNIVERSE_USD_LINE` = off | observe | enforce; the code's default is observe).**

- A screener candidate whose company is on the page only through non-US lines (ABC.L, ABC.AS) is no longer refused as
  "same company".
- Its US dollar line goes through every other addition filter: Common Stock, NYSE or Nasdaq, `_Retired_Symbols`, and
  the owner's Israel policy. The foreign-issuer filter is the one exception, because the foreign issuer is the reason
  it is added.
- A company that already has a US line is still refused, and only one dollar line is added per company.
- In observe the candidate is reported with no fundamentals call.

**7. WEAK NAMES (`TFB_UNIVERSE_QUALITY` = off | observe | enforce; the code's default is observe; read only when the
park lane is on).**

- A `.US` row is flagged when its Current Price is under `TFB_UNIVERSE_PENNY_USD` (1.00), its Market Cap is under
  `TFB_UNIVERSE_MICRO_CAP_M` (50 = USD 50 million), or its name is a blank-check company. It joins `_Universe_Watch`
  as "quality: weak: …".
- A day it reads well clears it, so its count restarts. Only a name weak for `TFB_UNIVERSE_PARK_DAYS` (20) trading
  days in a row is parked.
- It is parked through the park lane: the same per-run cap (25), the same row floor (6,512), and never a held symbol.
- Among names watched equally long, the worst leaves first: blank-check, then price, then small value.
- In observe it is reported as "would park".
- A blank cell, or a row outside the US (not in dollars), never flags.

`read_page` now also reads Current Price and Market Cap when the page has them. `parse_num` reads "$1,234.50",
"3.2B" or "350M", and returns nothing for "N/A" or "-". The self-test covers the new rules. The report and the run
log count the weak names and name the dollar lines added.

**`.github/workflows/universe_maintenance.yml` 1.2.0.** This follows the owner's approval of 8 Dec. When the
repository variable is empty:

- `TFB_UNIVERSE_USD_LINE`, `TFB_UNIVERSE_QUALITY` and `TFB_UNIVERSE_IPO` map to enforce. The IPO lane was observe
  until now, and it found five seasoned new listings on 6 Dec.
- `TFB_UNIVERSE_ADD_FOREIGN` maps to 1, so the dollar lines of foreign companies join the weekly additions.

`TFB_UNIVERSE_PENNY_USD` and `TFB_UNIVERSE_MICRO_CAP_M` are mapped plain. The main switch, `TFB_UNIVERSE_MAINT`, is
unchanged: it is enforce today.

**`ci.yml` 1.1.148** runs `tests/test_universe_maintenance_v120.py` (W1 to W7) in the lean lane.

**Review on PR #1208 (Codex P2 ×2), fixed in the same PR:**

- **A weak name is its own kind of evidence.** `evidence_kind` names three kinds: red, quality and weak. A stale-bar
  row of 30 sessions that turns into a weak name starts at 1, not 31, and a stale bar never carries a weak count on.
- **A weak name in observe never reaches the retirement plan,** neither the quality path nor the unreadable-row path.
  In observe it is reported only as "would park". In enforce, a weak name that left the active US list still retires
  as a delisting. Tests: W8.

## The row floor binds the removals

Global_Markets has 6,571 rows. The floor is 6,512, the same figure the publication finaliser
(`finalize_decision_publication.py`), the surface-freshness audit and the full-refresh coverage audit require. So
about 59 rows can leave before the floor stops the parking. The weak names leave worst first within that room, and
the rest are reported "cap reached".

The weekly additions (new listings, dollar lines) widen the room. Lowering the floor is a separate, coordinated change
across those three scripts, and it is not part of this PR.

## When it acts

- **New listings and dollar lines:** the next weekly additions run, from Sun 13 Dec Riyadh. At most 25 a week, new
  listings first (at most 5).
- **Weak names:** they are watched from the next run. The first parks come after 20 trading days in a row, early
  January; the sync removes them at its next write.

## Tests

`tests/test_universe_maintenance_v120.py`:

- **W1:** number parsing.
- **W2:** the three reasons; a healthy, blank or non-US row never flags.
- **W3:** a watched name clears on a good day.
- **W4:** the lane gate, worst first, held names kept, the floor and the cap.
- **W5:** the dollar line in enforce, in observe (no fundamentals call) and off (v1.1.0); one line per company; the
  Israel policy still wins; a retired line is never re-added.
- **W6:** `run()` end to end on a page with the two columns, in observe, with the park lane off, and on a page
  without them.
- **W7:** the knobs and the workflow defaults.

The v1.0.0 / v1.1.0 suite passes; its version literals now read `SCRIPT_VERSION`, and its lanes check includes the
two new keys. Results: 115 passed; every test that reads `ci.yml` or this script passes (1,422); the repository
workflow audit shows 0 errors and 0 warnings.

## Owner steps

Merge. No Render deploy and no ENV. To hold a lane back, set its repository variable: `TFB_UNIVERSE_USD_LINE`,
`TFB_UNIVERSE_QUALITY` or `TFB_UNIVERSE_IPO` to observe or off, or `TFB_UNIVERSE_ADD_FOREIGN` to 0.

## Rollback

Revert, or set `TFB_UNIVERSE_USD_LINE=off`, `TFB_UNIVERSE_QUALITY=off`, `TFB_UNIVERSE_IPO=observe` and
`TFB_UNIVERSE_ADD_FOREIGN=0`. A parked row comes back by deleting its `_Retired_Symbols` line and pasting the symbol
into Global_Markets column A.
