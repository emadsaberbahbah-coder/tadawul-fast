# Commit sheet: rebound_watch 1.2.0 [EARN-DROP], a fresh report's drop keeps a name off the rebound list

Date: 8 Dec 2026, morning review. The owner asked at 09:51 Riyadh: "check errors in system wrong analysis".

## What was wrong

Today's Daily Plan (1.31.0 [REBOUND]) took its one pick from the rebound list's first place. That name had:

- reported after the close on 1 Dec;
- fallen 19.4 % the next session (336.00 to 270.88) on a report whose net new customers were the fewest in two years and whose next quarter was guided to slower growth;
- then fallen to 257.13 by 7 Dec.

The list ranks by the analysts' upside. The name's target on the page read 443.0027 on every day from 3 to 8 Dec, while the consensus read elsewhere had already moved to about 416. Analyst targets are revised days after a report, so the upside reads highest exactly when it is least reliable.

The plan's own measurement agrees (`v_target_revision`, views 1.44.0, defect 7). The edge sits with targets raised in the last 14 days (1W: 79.7 % of days ahead, t 2.14). A target that was cut or left unchanged showed no edge.

On the day itself, the engine's own call was STRONG_SELL, the US market was in a shock, and the News Gate read CAUTION.

## The change

`scripts/rebound_watch.py` 1.2.0 [EARN-DROP]:

- The check covers names whose last report is 20 days old or less (`TFB_REBOUND_EARN_DROP_D`; 0 = off). The report date comes from the EODHD calendar, as in 1.1.0.
- Each such name is compared with the last daily close before the report, read from EODHD daily bars (the 10 days before the report).
- A price 10 % or more under that close (`TFB_REBOUND_EARN_DROP_PCT`) leaves the name out with the reason "fresh report drop (fell N % since the report of YYYY-MM-DD)".
- A name in the window whose close could not be read is left out too ("fresh report (the move since the report of ... was not read)"). The list feeds a buy, so an unread case is not passed.
- The next names move up, and arm E follows.
- The page states the rule and lists the names it left out.
- The log prints counts only.
- A run given its own calendar (tests) reads only the closes it is given, as 1.1.0 does for the last reports.
- The screen, the ranking, the freeze and arm E are unchanged.

On today's real list the rule would have left out only the first name (−20.7 % against its 30 Nov close). The next names reported 29 to 40 days ago and stay.

## Gate and rollback

`TFB_REBOUND_EARN_DROP_D=0` turns the check off. The workflow maps both knobs (20 and 10 by default).

## Not changed today

The list is frozen once a day (the 8 Dec list was frozen at 00:20 Riyadh), so the rule applies from the next cut. Today's pick is handled by review: the owner was told not to place it.

## Tests

- `tests/test_rebound_watch_v120.py` E1–E6 cover the rule, the window and the line, the unread close, the off switches, the list after the rule, the page, a whole run, the knobs, the workflow, the pin and the lane.
- The 1.0.0 / 1.1.0 suite now reads the version.
- The rebound, Daily Plan rebound, paper book and manifest-pin suites were re-run: 75 passed.

Not a licensed financial adviser; the owner decides and executes every trade.
