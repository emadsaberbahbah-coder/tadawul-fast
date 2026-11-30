# Commit sheet: daily_plan 1.16.0 [KEEP-SIZE]: a kept pick keeps its size, observe first

Date: Mon 30 Nov 2026, afternoon, Riyadh.

Owner's request (13:13, in Arabic): start all the improvements of the 30 Nov review. This is improvement 1.

## Why

Sunday's plan had two picks, and their DAY buys were queued at IBKR. Monday's cut kept both and added a third. It
split the same budget three ways, so each kept pick shrank by a third. Both queued orders then had to be changed by
hand. That took ten instructions, eight cancellations, four rejections and two duplicate orders.

The plan re-sizes every pick at every cut. A pick that is kept can already have an order at the broker.

## What

`TFB_PLAN_KEEP_SIZE` = off | observe (default) | on.

**The rule (PURE `keep_size_plan`):**

- A pick kept from the previous plan, and not executed there, keeps that plan's shares. It neither shrinks nor grows.
- If the position cap now allows fewer shares, it takes the cap's shares.
- The new picks share the deployable cash that is left, each up to the cap.
- A new pick whose share buys under one share, or under the minimum ticket, waits in the pipeline. The last new pick
  waits first. Its reason reads "cash: the kept picks hold their size; <n> SAR is left for a new pick, below <the
  minimum>".
- If the cash no longer covers the kept sizes, the rule does not apply that day. The plan splits as before.
- The rule sizes every name that passed the checks before the cash. So a kept pick that the equal split would leave
  out for cash stays, when its own size is covered (Codex P2 on #1129).

**observe (the default) changes no size.** Each pick whose size would differ carries one label:

- "[observe] keep-size: <n> share(s) as the previous plan sized it (today's split: <m>)"
- "[observe] keep-size: <n> share(s) from the cash the kept picks leave (today's split: <m>)"
- "[observe] keep-size: would wait (cash: the kept picks hold their size; ...)"
- "[observe] keep-size: would be bought, <n> share(s) ... (today's split leaves it out)"

The run prints one line of counts: kept picks, sizes that would differ, new picks that would wait.

**on applies the rule.** A kept pick reads "kept at the previous plan's <n> share(s)". Sizing is a live rule, so `on`
needs the owner's approval. `off` is 1.15.0 exactly.

The previous plan's shares are read from the plan's own ledger (`_Daily_Plan`, the `Qty` of the last plan day's
unexecuted picks). No new read.

## Files

| File | Change |
|---|---|
| scripts/daily_plan.py | 1.15.0 -> 1.16.0 |
| .github/workflows/daily_plan.yml | 1.13.0: passes `TFB_PLAN_KEEP_SIZE`, default `observe` |
| scripts/verify_deployment.py | the version pin |
| tests/test_daily_plan_v1160_keep_size.py | new: K1-K4, 11 tests |
| tests/test_daily_plan.py, tests/test_daily_plan_v1150_exdiv_shift.py | one assertion named exactly; the version pin |

## Evidence

- `tests/test_daily_plan_v1160_keep_size.py`: 11 passed.
- Every suite that reads daily_plan: 362 passed.
- Hand mutants: 15 of 15 killed. Nine on the rule (no cap, no cash check, the kept cash ignored, the first new pick
  dropped, observe dead, observe dropping a pick, observe changing a size, the wrong ledger rows, no minimum ticket)
  and six on the Codex fix (sizing after the cash filter, a cash reason kept, other reasons lost, the picks taken from
  the split, no observe label, an ex-dividend label written twice).

## Deploy

No deploy step. The script runs from GitHub Actions on main. The default is `observe`, so no size changes on merge.
To switch the rule on, the owner sets the repository Variable `TFB_PLAN_KEEP_SIZE` to `on`.
