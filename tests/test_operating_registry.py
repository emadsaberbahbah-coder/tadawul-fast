"""config/operating_registry_v1.json - the registry of the system's operation from 4 Jan 2027 (O1): what a draft may say, and what the
freeze binds."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REG = json.loads((ROOT / "config" / "operating_registry_v1.json").read_text(encoding="utf-8"))
EIGHT = ("O1_decision_identity", "O2_evidence", "O3_execution", "O4_capital", "O5_counterfactuals", "O6_evaluation", "O7_learning", "O8_promotion")


def test_o1_the_eight_requirements_and_the_three_records():
    assert all(REG[k] for k in EIGHT) and set(REG["records"]) == {"recommended", "simulated", "actual", "four_quantities", "paper_portfolio", "rule"}
    assert "never stands in for a simulated outcome" in REG["records"]["rule"]
    assert "HOLD and NO BUY are decisions" in REG["O1_decision_identity"]["a_decision"] and "no reason to buy" in REG["starts"]["not_a_reason"]


def test_o1_paper_unless_the_owner_names_another_mode():
    modes = REG["modes"]
    assert modes["in_force"] == "paper" and modes["paper"]["real_money_for_new_picks"] == "none"
    assert "The owner alone" in modes["set_by"] and "reads as paper" in modes["set_by"] and "No code, default or workflow sets it" in modes["set_by"]
    assert set(modes) == {"in_force", "set_by", "paper", "stage_0", "owner_limits", "funded_eligibility"}


def test_o1_what_the_reviewer_changed_on_0_1_0():
    """ChatGPT, 22 Dec 2026, CHANGE before freeze: agreement is needed for funding, the rebound list is a paper challenger, the horizons, a
    simulation that reserves before the open, two kinds of NO BUY, and an authorized quantity that can only be smaller."""
    funded = REG["modes"]["funded_eligibility"]
    assert len(funded["all_of"]) == 5 and "never authorizes funding" in funded["a_weak_difference"] and "new decision" in funded["one_page_only"]
    assert "never funded through the primary picker" in REG["scope"]["sources"]["rebound_list"] and "funding a pick of the rebound list" in REG["modes"]["stage_0"]["never"]
    assert REG["O5_counterfactuals"]["horizons_sessions"] == {"measured": [1, 5, 20, 60], "longer_diagnostics": [90, 180, 365]}
    run = REG["O3_execution"]
    assert "pays for no purchase at that open" in run["reservations"] and run["conventions"]["slippage_on_stops_pct"] == {"primary": 0.2, "sensitivities": [0.0, 0.5]}
    assert "stays as it is" in run["arm_A"] and len(run["conventions"]) == 19
    assert set(REG["O2_evidence"]["two_kinds_of_no_buy"]) == {"economic", "technical", "both"} and "can only be smaller" in REG["O4_capital"]["authorized_quantity"]
    said = REG["O1_decision_identity"]["a_decision"]
    assert all(word in said for word in ("BUY", "HOLD", "NO BUY", "SELL HALF", "RAISE STOP", "VERIFY")) and "US-listed equities" in REG["scope"]["securities"]
    assert len(REG["starts"]["delivery_before_the_freeze"]) == 6 and len(REG["found_in_the_code_by_the_reviewer"]) == 5
    assert "Nothing is promoted early through O1" in REG["O8_promotion"]["by"] and "not the restricted pilot" in REG["modes"]["stage_0"]["route"]


def test_o1_what_the_reviewer_ruled_on_0_2_0():
    """ChatGPT, 23 Dec 2026, CHANGE before freeze: the five open points answered, a paper portfolio that executes in paper mode, the loss
    capacity that remains, a decision for each source, and what the freeze has to reproduce."""
    run, cap = REG["O3_execution"], REG["O4_capital"]
    assert "at or under the limit" in run["conventions"]["open_below_the_limit"] and "strictly under" in run["conventions"]["open_above_the_limit"]
    assert "open less 0.2 %" in run["conventions"]["open_below_the_stop"] and "0.1 % of the median daily share volume of the 20" in run["conventions"]["partial_fill"]
    assert run["conventions"]["liquidity_sensitivities"] == ["half that quantity", "fills at the open alone"] and "official opening print" in run["a_model_not_the_broker"]
    assert "97 % to 101 %" in REG["O5_counterfactuals"]["hypothetical_ticket"] and "10 % of the simulated equity" in REG["O5_counterfactuals"]["hypothetical_ticket"]
    assert "immediately before the pilot is activated" in cap["pilot_drawdown"] and "starts at a cumulative pilot profit of zero" in cap["pilot_drawdown"]
    assert "account's currency" in cap["remaining_loss_capacity"]["unit"] and "counted once" in cap["remaining_loss_capacity"]["sum"][2] and "remaining loss capacity" in REG["modes"]["owner_limits"]["unchanged"]
    assert set(REG["records"]["four_quantities"]) == {"recommended", "executable_paper", "authorized_real", "filled"}
    assert "never the paper one" in REG["records"]["paper_portfolio"] and "for each source" in REG["O1_decision_identity"]["a_decision"]
    assert "One definitive decision" in REG["O1_decision_identity"]["by_source"] and "never as no trade" in REG["broker_capture"]["missing"]
    assert {"scripts/market_regime.py", "scripts/ibkr_history.py", ".github/workflows/ibkr_history.yml"} <= set(REG["parents"])
    assert len(REG["ruled_by_the_reviewer_on_0_2_0"]) == 5 and len(REG["to_be_proved"]) == 3 and "no decision is cut for it" in REG["session_calendar"]


def test_o1_no_funded_start_before_4_jan_and_only_on_every_condition():
    """ChatGPT, 23 Dec 2026, on the owner's request to start the next day: new purchases on paper; stage_0 unchanged from 4 Jan at the earliest."""
    start = REG["starts"]["funded_start"]
    assert start["earliest_session"] == REG["starts"]["first_session"] == "2027-01-04" and len(start["all_of"]) == 5
    assert any("exact numbers" in x for x in start["all_of"]) and "promises none" in start["no_promise"]
    assert "not delayed" in start["holdings_meanwhile"] and "Nothing is sold to show" in start["holdings_meanwhile"] and REG["modes"]["in_force"] == "paper"


def test_o1_stage_0_is_the_reviewers_and_no_wider():
    s = REG["modes"]["stage_0"]
    assert s["limits_pct_of_account"] == {"new_exposure_in_all": 10.0, "a_name": 5.0, "planned_loss_a_position": 0.25, "planned_loss_in_all": 0.75,
                                          "suspend_new_entries_at_pilot_drawdown": 1.0, "terminate_at_pilot_drawdown": 1.5} and s["open_positions_most"] == 3
    assert "explicit acceptance" in s["needs"] and {"averaging down", "a first exposure of 20 %"} <= set(s["never"])
    looks = REG["O8_promotion"]["looks_closed_weeks"]
    assert [looks[w]["alpha"] for w in ("13", "26", "39", "52")] == [0.0, 0.0025, 0.0075, 0.015] and abs(sum(v["alpha"] for v in looks.values()) - REG["O8_promotion"]["alpha_in_all"]) < 1e-12
    assert len(REG["O8_promotion"]["conditions"]) == 7 and REG["O8_promotion"]["no_date_is_promised"] is True


def test_o1_what_the_reviewer_ruled_on_0_3_0():
    """ChatGPT, 23 Dec 2026: a check funds only on PASS and apart from the picker's settings, stage_0 funds nothing today and is not
    widened, the feasibility arm is paper, an unfunded paper purchase is executed on paper, and no funded mode restarts by itself."""
    funded = REG["modes"]["funded_eligibility"]
    checks = funded["funding_checks"]
    assert "final authorized quantity" in funded["all_of"][-1] and "0.35 %" in checks["checks"]["cost"] and "after every reduction" in checks["checks"]["cost"]
    assert checks["each_reads"] == ["PASS", "BLOCK", "UNKNOWN"] and set(checks["checks"]) == {"cost", "loss_limit", "group_cap", "evidence_ready", "news_and_macro"}
    assert "off or observe changes nothing" in checks["independent"] and "BLOCK and UNKNOWN both" in checks["only_pass_funds"]
    small = REG["modes"]["stage_0"]["feasibility"]
    assert "funds nothing" in small["found"] and "not raised" in small["not_the_answer"] and "recomputed" in small["o8_pass"]
    arm = REG["feasibility_arm"]
    assert arm["limits_pct_of_simulated_equity"] == {"exposure_in_all": 7.0, "a_name": 7.0, "planned_loss_a_position": 0.65, "planned_loss_in_all": 0.65,
                                                     "suspend_new_entries_at_drawdown": 1.0, "terminate_at_drawdown": 1.5, "commission_ceiling_of_ticket": 0.35}
    assert arm["open_positions_most"] == 1 and "authorizes nothing" in arm["is"] and "Paper only" in arm["is"]
    assert "whatever the real authorization is" in REG["O3_execution"]["unfunded_and_rejected"]
    assert len(REG["daily_readiness"]["reads"]) == 6 and "decides nothing" in REG["daily_readiness"]["is"]
    assert {"scripts/us_sessions.py", "scripts/capture_safety.py"} <= set(REG["parents"]) and len(REG["ruled_by_the_reviewer_on_0_3_0"]) == 5


def test_o1_what_the_reviewer_ruled_on_0_4_0():
    """ChatGPT, 23 Dec 2026: how a suspension ends and a termination does not, one currency, and what a decision is."""
    life = REG["suspensions"]["lifted"]["funded_modes"]
    assert "later session" in life["stale_evidence_or_another_cause"] and "explicit written authorization" in life["drawdown_suspension"] and "reconciled" in life["drawdown_suspension"]
    assert "for good" in life["termination"] and "newly reviewed authorization" in life["a_subsequent_pilot"]
    text = json.dumps(REG)
    assert "automatic restart" not in text.replace("no automatic restart in either funded mode", "") and "starts again by itself" not in text
    assert any("exact numbers" in x and "owner_limits" in x for x in REG["starts"]["funded_start"]["all_of"])
    room = REG["O4_capital"]["remaining_loss_capacity"]
    assert len(room["sum"]) == 4 and "frozen initial equity" in room["limit"] and 0.9 + 0.75 > 1.5 and "UNKNOWN" in room["rule"]
    who = REG["O1_decision_identity"]["receipt"]
    from scripts import decision_receipt as dr
    assert set(who["statuses"]) == {*dr.STATUS, "any_other_or_a_ticket_that_is_not_whole"} and dr.WINDOW_H == 4.0 and "four hours" in who["window"]
    assert "alphabetical" in who["priority"] and "never turns a valid paper BUY" in who["funding"] and "never replaced" in who["a_defect_found_later"]
    assert {"scripts/decision_receipt.py", "scripts/plan_publication.py"} <= set(REG["parents"]) and len(REG["ruled_by_the_reviewer_on_0_4_0"]) == 4


def test_o1_what_the_reviewer_ruled_on_0_5_0():
    """ChatGPT, 23 Dec 2026, CHANGE before freeze: four clarifications, and the code has the registry's own numbers."""
    from scripts import decision_receipt as dr
    from scripts import paper_ledger as pl
    from scripts import paper_portfolio as pf
    from scripts import plan_publication as pp
    assert "conditional on the primary picker" in REG["scope"]["sources"]["rebound_list"] and "decide independently" not in json.dumps(REG)
    own = REG["O4_capital"]["paper"]["own_lines"]
    assert (own["open_positions_most"], own["cash_floor_pct"], own["a_name_pct"], own["planned_loss_a_position_pct"], own["planned_loss_in_all_pct"]) == (
        pf.LIMITS["positions"], pf.RULES["floor_pct"], pf.LIMITS["name_pct"], pf.LIMITS["loss_pct"], pf.LIMITS["loss_all_pct"]) and own["open_positions_most"] == 9
    arm = REG["feasibility_arm"]["limits_pct_of_simulated_equity"]
    assert pl.F1 == {"positions": REG["feasibility_arm"]["open_positions_most"], "name_pct": arm["a_name"], "exposure_pct": arm["exposure_in_all"], "loss_pct": arm["planned_loss_a_position"],
                     "loss_all_pct": arm["planned_loss_in_all"], "cost_pct": arm["commission_ceiling_of_ticket"], "suspend_dd_pct": arm["suspend_new_entries_at_drawdown"],
                     "terminate_dd_pct": arm["terminate_at_drawdown"]}
    # ChatGPT's ruling of 24 December: the arm's feasibility under the tariff is a registered assumption, and the code's own figures
    start = 80000 / 3.75                                                       # the paper book's own start, as its workflow sets it
    said, told = pf.feasibility(start, pl.F1, pf.RULES), REG["feasibility_arm"]["tariff_feasibility"]
    assert (told["largest_first_ticket_pct_of_start"], told["three_minimum_orders_bp_of_that_ticket"], told["ceiling_bp"]) == (pl.F1["name_pct"], said["bp_of_the_largest_ticket"], said["ceiling_bp"])
    assert (told["smallest_ticket_three_orders_pct_of_start"], told["smallest_ticket_two_orders_pct_of_start"]) == (
        round(said["smallest_ticket_three_orders"] / start * 100, 2), round(said["smallest_ticket_two_orders"] / start * 100, 2))
    assert told["word"] == said["word"] == pf.TARIFF == "infeasible under the tariff" and told["smallest_ticket_three_orders_pct_of_start"] > told["largest_first_ticket_pct_of_start"]
    assert "three charged orders" in told["assumptions"] and "no evidence that the selection failed" in told["reading"] and "No line of the arm is relaxed" in told["not_the_answer"]
    assert "in two, each order paying the minimum by itself" in REG["modes"]["funded_eligibility"]["funding_checks"]["checks"]["cost"]
    assert list(pl.HORIZONS) == REG["O5_counterfactuals"]["horizons_sessions"]["measured"] and list(pl.LONGER) == REG["O5_counterfactuals"]["horizons_sessions"]["longer_diagnostics"]
    assert "stays a BUY on the record" in REG["suspensions"]["recorded_as"] and "Permanent" in REG["feasibility_arm"]["termination"]
    assert "never free for another purchase" in REG["O4_capital"]["paper"]["unresolved"] and {*dr.FILES, *pp.FILES, "scripts/paper_portfolio.py", "scripts/paper_ledger.py"} <= set(REG["parents"])


def test_o1_what_the_reviewer_ruled_on_0_7_0():
    """ChatGPT, 24 Dec 2026, on the paper ledger 81057265 and the calendar: what the ledger is bound to, what stops it for good, what an amendment
    says, the sealed entry, three risks told apart, and the calendar's run among the producers."""
    from scripts import exit_plan as ep
    from scripts import paper_ledger as pl
    from scripts import paper_portfolio as pf
    from scripts import plan_publication as pp
    assert REG["version"] in ("0.12.0", "1.0.0") and len(REG["ruled_by_the_reviewer_on_0_11_0"]) == 6 and len(REG["ruled_by_the_reviewer_on_0_10_0"]) == 6 and len(REG["ruled_by_the_reviewer_on_0_9_0"]) == 6 and len(REG["ruled_by_the_reviewer_on_0_7_0"]) == 5 and len(REG["ruled_by_the_reviewer_on_0_8_0"]) == 6
    O5, ledger = REG["O5_counterfactuals"], REG["O2_evidence"]["of_the_paper_ledger"]
    assert len(ledger["bound_once"]) == 4 and "ten sessions" in ledger["waited_for"] and pl.WAIT == 10 and pl.ENDED == ("contradicted", "withdrawn")
    stop = REG["O5_counterfactuals"]["when_evidence_stops_answering"]["an_interruption"]
    assert "limited to %d combinations" % pl.COMBINATIONS in stop and "An interruption cannot restart a waiting period" in stop and "no evidence for promotion or funding" in stop
    assert set(O5["when_evidence_stops_answering"]) == {"a_price_or_an_event", "an_interruption", "a_decision", "a_contradiction", "other_settings_or_broken_ties", "never_mixed"}
    said = O5["an_amendment"]
    assert len(said["it_says"]) == 5 and "None exists" in said["today"]
    assert "sealed in the record of the cut" in O5["hypothetical_ticket"] and "never worked out again" in O5["hypothetical_ticket"]
    risks = REG["O4_capital"]["three_risks_told_apart"]
    assert set(risks) == {"planned_stop_risk", "shock_state_floor", "gap_exposure", "in_a_report"} and "15 %" in risks["shock_state_floor"] and ep.knobs()["state_floor_pct"] == 15.0
    assert "not the most that can be lost" in risks["shock_state_floor"] and pf.GAPS_PCT == (5, 10, 20)
    assert {f for x in pp.PRODUCERS.values() for f in x} <= set(REG["parents"]) and "calendar_sync" in REG["settings_note"]
    before = O5["when_evidence_stops_answering"]
    assert "a number of its own" in before["a_decision"] and "the first one that was proved" in before["never_mixed"] and "ends at a later gap" in before["a_price_or_an_event"]
    assert "same picks on the same tickets" in json.dumps(REG, ensure_ascii=False)
    text = (ROOT / "scripts" / "paper_ledger.py").read_text(encoding="utf-8")
    assert "only a registered amendment goes on from there" in text


def test_o1_a_draft_binds_nothing_and_a_freeze_binds_every_parent():
    assert REG["status"] in ("draft", "frozen") and all((ROOT / p).is_file() for p in REG["parents"])
    if REG["status"] == "draft":
        assert REG["frozen_on"] is None and set(REG["parents"].values()) == {None} and REG["settings"] is None
    else:
        assert REG["frozen_on"] and REG["settings"] and not REG["open_for_the_reviewer"] and not REG["parents_to_add_when_they_exist"]
        for path, digest in REG["parents"].items():
            assert hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == digest, path


def test_o1_no_account_figure_and_no_name_of_a_security():
    text = json.dumps({k: v for k, v in REG.items() if k != "settings"})      # the settings of a frozen registry are the producers' own names and values: held by freeze_registry.settings_fault
    assert "SAR" not in text and "USD" not in text and "$" not in text and ".US" not in text


def test_o1_what_the_reviewer_ruled_on_0_11_0():
    """ChatGPT, 26 Dec 2026, on the ledger 0e770cce and the freeze 15a0899f: one word for what is measured, what proves each prerequisite, and which
    rehearsals the freeze rests on."""
    import datetime as dt
    from scripts import decision_receipt as dr
    from scripts import freeze_registry as fr
    starts = REG["starts"]
    assert len(starts["prerequisites"]) == len(starts["proved_by"]) == 2 and all(x.startswith("selection_arms 2026-12-24 ") for x in starts["proved_by"]) and "24 Dec 2026" in starts["prerequisites"][0]
    assert starts["rehearsals"] == ["2026-12-28"] and all(dr.session_open(dt.date.fromisoformat(d)) and d < starts["first_session"] for d in starts["rehearsals"])
    from scripts import selection_arms as sa
    assert fr.ARMS == sa.REHEARSAL and set(fr.READINGS) == {sa.SOURCES[0][1], sa.LIMITED[1]}
