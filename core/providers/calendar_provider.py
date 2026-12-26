#!/usr/bin/env python3
# core/providers/calendar_provider.py
"""
================================================================================
Calendar Provider — v1.6.0 (HOW EACH DIVIDEND REQUEST WENT)
================================================================================
NEW module (owner greenlight 2026-07-05; Forward-Looking Layer plan, Phase F1).

v1.6.0 (2026-12-24) — a dividend request that failed is not "no dividend".
WHY: the pre-freeze follow-up that ChatGPT's reviews of #1359 kept apart. The
two dividend readers leave a symbol out for a timeout, an HTTP error and an
honest empty list alike; the plan then bought a name as one without a
dividend. The house has paid for that once: a special dividend of 22 % of the
price that was on no page.
WHAT: fetch_next_exdiv_report(symbols, days_ahead, today) -> (details, asked):
the declared dividend with its amount, and for EVERY symbol how its request
went, in the words of the earnings report. An answer is read whole
(_div_read): an entry without a whole ex-date makes it malformed. A lost
answer (timeout, 429, 5xx) is asked for up to three times. It is counted from
the caller's own day. fetch_event_context_report uses it for its one dividend
request a name and hands both on ("dividends", "paid").
EVERY SYMBOL OF ONE REQUEST HAS ITS ANSWER (_div_requests), in the two older
readers too: QQA.NS and QQA.NSE are one request, the second had no dividend
of its own, the fallback was asked about it alone, and the order of the list
decided whose earnings date it moved.
AFTER CHATGPT'S REVIEW OF 10c21c5a: an answer's every dividend ahead is kept
("every", the earliest first; _div_details_of) and not its next one alone -
0.05 on one day hid 8.00 on the day after it. An entry that names another
security or carries the provider's error is not the asked security's own
(_div_foreign, _div_error): the answer is malformed. The fallback's ex-date is
given also where the primary names another ("others"): the caller keeps both.
AFTER ITS REVIEW OF 577ef970: whose an entry is and whether it can be relied
on are two questions. A whole day beside an error of the provider is known,
without an amount; an entry of another security gives no day. The rule that
says which spellings are one security stands in core/symbols/security.py, for
the plan and the receipt too, under its old names here. AFTER ITS REVIEW OF
d5b16476: the dividend requests go by it too - the venue first, the class
spelling of the endpoint after it. QQA.IS and QQA.IS.US were one request, for
the US class share, and the listing's dividend was nobody's.
AFTER ITS REVIEW OF 4872a6e5: what an answer calls its security is read by the
same rule (core/symbols/security.py, names_asked) and no longer by its letters:
QQA.L is QQA.LSE's own, and QQA.IS is not the US class share QQA.IS.US.
AFTER ITS REVIEWS OF 47d06934 AND b989a776: and never by what the pages'
normalizer makes of it - a share's bare NG was natural gas, and LSE:QQA was
QQA.US - while a name that says it is an index, a pair, a coin or a future is
one: QQA.INDX is no class of QQA. After its review of 334dd86e the REQUEST of a
page's name has its exchange before anything is made of it as well (page_word):
NYSE:NG is asked about as NG.US, and LINK-B.DE where LINK.B.DE is. An answer is
held to its letters as before.
Added: 7 (_div_requests, _div_read, _div_foreign, _div_error, _div_details_of,
_div_detail_on, fetch_next_exdiv_report). Removed: 0.

v1.5.0 (2026-12-23) — a request that failed is not an empty answer.
WHY: ChatGPT's review of PR #1359 at fa11e129 (P1-2). fetch_earnings_map
returns {} for a timeout, for an HTTP error, for an answer that is an error
object and for an honest "nothing is scheduled" alike, so the calendar tab
could not tell a name without a report in sight from a name nobody had been
answered about, and the Daily Plan cleared both.
WHAT: fetch_earnings_report(symbols, days_ahead) -> (dates, asked). dates is
fetch_earnings_map's own answer, value for value. asked[SYMBOL] = {"outcome",
"why"} for every symbol given: "answered" (its code was in a request that
came back as an earnings list, with or without a date for it), "failed" (the
request raised, timed out, or its answer was no earnings list), "rejected"
(the provider answered 404 for that one code), "not covered" (it has no code
at the provider, or its market is the Saudi one, which the provider does not
cover) or "not asked" (no key, the run's request limit). An answer that is a dict
without an "earnings" list, or anything that is no list, is no answer: the
batch is logged as failed where it used to read as empty. fetch_earnings_map
is that function's first value. fetch_event_context_report(symbols) (+ the
_sync wrapper) -> (fetch_event_context's own answer, {"earnings": asked}); a
name the Yahoo fallback gave a date for is "answered" by it. fetch_event_context
and every other function are v1.4.0.
After the review of 61ac5169 (P1-2, P1-3), still 1.5.0, in _earnings_read:
ONE COLLECTION OF AN OBJECT'S IDENTITIES (local_ids) for every decision about
identity - whether it names itself, whether it is identified, whose its
report is - so that an entry named by the sole key of its box inherits
nothing. A DAY IN A NAME'S LIST: the mark begins at the name field itself, so
a day beside the code in a list makes the answer malformed, and such a day is
no name (it does not put the code in doubt).
After the review of eb40a90f (P1-2, P1-3, P2-1), still 1.5.0, all in
_earnings_read: THE SOLE KEY OF A BOX NAMES ITS ENTRY (named, the resolver) -
a key over nothing but reports is handed to the resolver apart, as a label,
and where the entry's names establish no security without it the label is
its name too (the last step had left such an entry with no code at all, and
its near day was nobody's). A DAY IN A LIST IS A DAY (examine, a_day): the
mark that a calendar day stands in an object of a name's box is set by the
one traversal, also inside the object's lists; the search of its own
(dated) is gone. EVERY FIELD THAT ENDS IN "NAME" IS DESCRIPTION (describes).
After the review of a23f06d2 (P1-2, P1-3), still 1.5.0, all in _earnings_read:
A DAY IN A NAME'S BOX IS A REPORT WITHOUT A REPORT DATE (examine, dated): what
stands in a name's box stays quiet only while it is identity - an object there
that gives a calendar day in a field of its own ({"code": QQA, "date": its
fiscal day}) is a report that says no day of announcement, and the answer is
malformed. WHAT A SECURITY IS CALLED AND WHERE IT TRADES NAMES NOTHING (named,
describes): "name": "JD.com" and "exchange": "U.S" have a foreign code's shape
and were taken for a second security. A KEY OVER NOTHING BUT REPORTS IS THEIR
LABEL (named, reports_only): it was added to the names of the box, and the
entry around a child's report became "of two codes".
After the review of ac0eff29 (P1-1, P1-2), still 1.5.0: A SECURITY'S KEY NAMES
THE OBJECTS OF A LIST UNDER IT (_earnings_read's examine): the key's identity
passes through lists, so that a fiscal-only object in a list under "QQA.US"
is a report of QQA without a date, as it is directly under the key. A BOXED
NAME IS READ BY THE ROLES OF ITS FIELDS (named): a list's values are names;
of an object, a key that is a security's code, what its identifier fields
(code, symbol, ticker) hold, and of every other field only a whole code - an
exchange's "US" or a company's name is description, whatever other security
is asked beside it; a report inside the box is no part of the name.
After the review of 6c6d7cee (my own A, B, C before it; its P1-1 to P1-3),
still 1.5.0: ONE RESOLVER FOR WHOSE A REPORT IS. Everything that names a
report goes, as it was given, to the one reading of names (_earnings_read):
its own names; EVERY code key above it (B: not the innermost and the
outermost alone); and - when none of its own names is a code - what it
INHERITS, the names of the object it stands inside: a report, a named object,
THE ANSWER ITSELF (P1-2: {"code": "QQA.US", "earnings": [{"report_date":
...}]}). A child whose name is there and is no code (null, "", "-", "#N/A",
its parent's own ticker) is its parent's - field presence does not decide; a
parent that names two securities hands both down, and its unnamed child is
nobody's; a child that names a code is its own. A NAME IN A LIST OR AN OBJECT
(C) is no name (malformed), and what the box holds is read with the other
names: one requested security keeps the report's day, a second code or a
text that is no code leaves it nobody's. AN IDENTIFIED OBJECT INSIDE A REPORT
DATE (P1-3) - named, or under a security's code - is no value of that date,
and without a report date of its own it is a report of its issuer that has
no date: that issuer is malformed too, and its fiscal "date" dates nobody.
THE EXAMINATION'S MARKS ARE NO TEXT (A): what examine() keeps with a report
stood under two text keys that a JSON answer can carry - a field of that
name hid a near report date behind its own values; they are objects now.
AN ALIAS IS EXCLUDED BY THE SECURITY IT NAMES (P1-1; fetch_earnings_report):
QQA-IS.US, asked beside the listing QQA.IS, is the security of the listing's
untranslated code QQA.IS.US - by the normalized identity of every request of
the run, not by its spelling.
After the review of d816c215 (P1-1 to P1-4), still 1.5.0: ONE BOUNDED
EXAMINATION (_earnings_read's examine) takes the place of the three searches
that read the same evidence differently - the reviewer's recommendation. It
finds every report outside the entries of the earnings list and keeps with
each: the identities around it (the names it gives itself, the codes above
it, and - for one that has neither - the security of the report or named
object that it stands inside), the days that are its own (a report inside a
report date keeps its own identity and takes its day with it), and whether a
bound cut the examination short - one account for the whole of it: six
containers deep from the answer or from an entry, 5,000 elements of one list
or object, 20,000 containers. The list's place and what stands beside it are
examined together; a field that was given twice is opened. A REQUESTED CODE
IS NO ALIAS (fetch_earnings_report): the untranslated code of a listing
(QQA.IS.US for QQA.IS) is not read as the listing's own in its answer when
the page's own QQA.IS.US is asked in the same run.
After the review of 013bbe3c (P1-1 to P1-4), still 1.5.0: AN EXACT REQUESTED
TICKER IS A NAME, AND A PLACEHOLDER IS LITERAL (_earnings_read). A text that
is the exact ticker of a requested code names that code's security - NA beside
the code QQA.US, with NA.US asked, is a second security and no missing value.
A placeholder is known by a sign that no ticker holds ("#N/A", "N/A", "-");
NA, NAN and N-A are tickers' shapes. A REPORT BESIDE THE LIST IS READ TOO: an
empty earnings list, or one with a far date, does not answer for a report
under another key of the answer or inside one of its entries - each is opened
in turn. THE SEARCH IS BOUNDED AND SAYS WHEN IT WAS: by depth, by the elements
of one list or object and by the nodes it looks at; an answer that could not
be looked through is malformed, with or without its list - silence clears
nothing. THE ENCLOSING KEY IS A NAME: the code that a report stands under is
read with the names the report gives itself ({"QQA.US": {"ticker": null}} is
QQA's; a readable name of another security beside it leaves the entry
nobody's). THE PAGE THAT WRITES ".US" IS TAKEN AT ITS WORD (_explicit_us,
_calendar_code): QQA.IS.US is a US class share and is asked as written - the
repair into the Istanbul or Lisbon listing is for a ".US" that the normalizer
introduced (QQA.IS). The two share a normalized code and are two requests.
After the review of d8e850a2 (P1-1, P1-2, P1-3, P1-5), still 1.5.0: WHOSE AN
ENTRY IS, IS TOLD BY ITS READABLE CODE FIRST (_earnings_read). Beside a code
that can be read, two kinds of second name are missing values and no more: an
explicit placeholder ("-", "#N/A") and the code's OWN ticker without its venue
(QQA beside QQA.US) - and the own ticker is told before any weaker likeness
(QQA is also how QQAB.US begins: it does not make the entry two codes'). Any
other text that is no code leaves the entry nobody's. A NAME THAT IS A MARKER
IS READ: when every identity that can be read in the entry is ONE requested
security the entry is its own - malformed, and its day is kept; identities
that conflict give the day to nobody. A REPORT IN THE WRONG PLACE IS READ: an
object that gives a report date and is no entry of the earnings list - in the
list's place, under a key (its name, when it gives itself none), in a list
within the list, or as the answer itself - makes the answer malformed, not an
ordinary failure, and its day blocks. A BARE CLASS SPELLING IS A US CLASS
SHARE (_us_class): QQA-C and QQA-L are asked as QQA-C.US and QQA-L.US, the
code of the page's own QQA-C.US, before any venue translation - QQA.L, with
the page's dot, is still the London listing. THE FALLBACK IS ASKED ONLY UNDER
A TICKER THAT IS THE SYMBOL'S OWN (_fallback_is_its_own): QQA.L.US strips to
QQA.L, the London listing's ticker; under a ticker that this calendar would
ask about by another request code the fallback's word establishes nothing,
and it is not asked. Two spellings that share a source are one security.
After the review of b3b9da28 (P1-1 to P1-3, P2), still 1.5.0: A FIELD THAT IS
A MARKER WAS SAID, AND IS NO ORDINARY FAILURE (_earnings_read). The earnings
list given twice or under "Earnings" is no report for the request (malformed:
what was known does not clear on), and every entry that its values hold is
still read - a near report blocks. A report date given twice keeps each day
that is a date. A NAME that is a marker leaves the entry nobody's, for the
whole request: the doubt is not resolved by the field beside it. A second name
that is no code and points to no OTHER requested security ("-", "#N/A", the
code's own ticker) is a missing value, as a null is: the entry is its code's,
malformed, and its day is read; one that is cut from another requested code
names two. "A requested code" is one of THIS request (P2). EVERY SYMBOL OF ONE
REQUEST HAS ITS ANSWER (fetch_earnings_report): QQA and QQA.US, QQA.B and
QQA.B.US, QQV.L and QQV.LSE are one request; the symbols after the first had
no word of the provider's and were answered by the fallback alone.
request_code(symbol) is that request's code, for the calendar's run.
After the review of 28a1adda (P1-3, P1-4, P2), still 1.5.0: A CODE THAT IS A
REQUESTED ONE WITH SOMETHING AMISS IS NOBODY'S (_earnings_read): the requested
code with its end left off ("QQA.B", "QQA.B.U" beside QQA.B.US - the class
letter is not a venue), one that goes on after it, one with more than one class
sign or with nothing between two signs ("QQA..B.US", "QQA---B.US"), and the
requested code's letters with its signs set otherwise ("QQAB.US"). Its entry is
no report (malformed). The answer is another request's only for a whole code
of ANOTHER ticker or venue. A FIELD GIVEN TWICE IS A MARKER THAT IS NO VALUE
(_get_json): a tuple, which no JSON value decodes to - two "earnings" fields
of one object each no longer make a list of two entries. A field that the
reader reads, written in another case beside it or alone ("EARNINGS",
"Report_Date"), stands in that field's place as such a marker too. ONE ENTRY
UNDER BOTH SPELLINGS OF A REQUESTED CLASS, both asked, is that security's and
is given to each (P2).
After the review of 49f8b279 (P1-1, P1-3), still 1.5.0: ONE CLOCK - a caller
hands its own day in (fetch_event_context_report(symbols, today),
fetch_earnings_report(today=), both Yahoo readers) and every reading of the
report is counted from it: the request's window, which days are ahead, which
supplier names the earlier one. The provider's own day (UTC) is the day
before the calendar's (Riyadh) for three hours of every night. THE PRIMARY'S
OWN DAYS ARE SAID APART (asked[SYMBOL]["own"]): whether an answer replaces
what was known is the caller's to decide on the primary's own word and days.
AN ISSUER THAT CANNOT BE TOLD IS NO STRANGER: "QQA", "QQA.", "-", "#N/A" name
no security - an entry under such a text is nobody's (malformed). Only a
whole code - a ticker and its venue - of a security that was not asked makes
the answer another request's. A FIELD GIVEN TWICE WITH TWO VALUES in one
object of an earnings answer is taken as neither (_get_json): the order of
the fields decided between a clearance and a block.
After the review of ab5c4d2e (P1-1, P1-4, P1-5), still 1.5.0: EVERY report
after a name's first is handed on - there is no bound (a calendar is read
over two midnights, and runs fail on successive days). THE FALLBACK DOES NOT
ANSWER A READING THAT WAS NO REPORT: where the primary's own reading of a
name is "malformed", a date that Yahoo gives stays on the row - it blocks
when it is near - and the name stays malformed. AN ENTRY THAT NAMES TWO
SECURITIES IS NO REPORT: its own code beside a stranger's, or two strangers,
is "malformed" like two codes of the request; only an entry whose every name
is ONE code that was not asked makes the answer another request's.
After the review of 91494745 (P1-1 to P1-4; ruling 8), still 1.5.0: EVERY
UPCOMING DAY IS HANDED ON, NOT THE EARLIEST ALONE. With reports on the 9th
and the 12th the answer was "the 9th"; a calendar that is read a day later
then knows of no report at all. _earnings_read() gives every upcoming day
of a code (`more`), both Yahoo readers give every day of their reading
(_Reading.days, _Day.days), _yahoo_calendar_fill() unites the suppliers'
days, and asked[SYMBOL]["then"] names every report after the first.
THE REPORT'S DAY IS report_date AND NOTHING ELSE: the provider's "date" is
the end of the fiscal period - it stood in for an announcement, and a period
that ends on 31 December cleared a name. An entry without a report_date has
no report date. "MALFORMED" IS NOT "FAILED": an answer that could not be had
(HTTP 503, a timeout, no list, another request's answer) leaves what was
known yesterday standing for its time; a report that was read and is none
(a day that is no date or is missing, a name field that is no name, an
entry that is nobody's, a Yahoo value that is no date) does not - it may be
a nearer report. AN ENTRY WITH A DAMAGED NAME BESIDE A READABLE ONE keeps
its day for that one code (it must still block); readable names of two
codes stay unresolved.
After the review of da2b4d5e (P1-5, P1-6, P2), still 1.5.0: A DAY THAT HAS
PASSED IS LEFT OUT BEFORE THE EARLIEST IS CHOSEN (_yf_calendar_dates: 7 and
12 Nov read on 10 Nov give the 12th - the 7th was taken, thrown away as
past, and the history's 24 Dec cleared). AN ADVERSE DATE THAT WAS OBTAINED
IS KEPT, WHOEVER GAVE IT (_yahoo_calendar_fill with a report): Yahoo, asked
about a name because its ex-dividend date was missing, names an earlier
report than the primary did - the earlier one stands, and the row says
whose it is. A VALUE THAT IS NO DATE IS NO DATE (_whole_date, both Yahoo
readers): "2026-12-24x" was read by its first ten letters. A reading that
holds such a value raises _YahooNotADate with what could be read beside it:
that stays on the row - a near report still blocks - and the name's request
is "failed", so nothing is cleared on it. A FIELD THAT IS THERE IS READ
(_earnings_read): a null or empty code, symbol or ticker is no name and is
not skipped; the report's day is "report_date" whenever the entry has that
field - a false or a null there is no date, and the entry's "date" (the
provider's period end) is not read in its place.
After the review of a66133c9 (P1-6, P1-7), still 1.5.0: AN ANSWER IS ITS
REQUEST'S OWN BY EVERY NAME IT GIVES. The symbols it echoes, when it echoes
any, are a text of this request's codes - a list, a null or an empty text in
that place fails the request. Every name of an entry (code, symbol, ticker)
is a text and all of them are ONE code of the request; an entry that says
one code in one field and another in the next is the report of neither. A
report date is one whole date ("2026-12-24x" is none). TWO READINGS OF THE
FALLBACK THAT DISAGREE GIVE THE EARLIER DAY (_yahoo_calendar_one): a report
that may be near must still block. And a date that the fallback gave says
whose it is and what the primary request did: asked[SYMBOL] = {"outcome":
"answered", "supplier": "yahoo", "primary": {...}, "why": "by the Yahoo
fallback, the primary request failed: HTTP 503"}.
After ChatGPT's review of that correction (5b57d31b; P1-4, P1-5): EACH REQUEST
ANSWERS FOR ITS OWN CODES ALONE, AND AN ANSWER IS WHOLE OR IT HAS FAILED.
With the 404 split on, a three-code request that answered 404 was split; the
first half reported a name's earnings in two days, the second half answered
503, and the error of the second half threw the first half's answer away -
the calendar then kept an older, distant date for that name. And an HTTP 200
that carried an error beside an empty list, a list that held null, and an
entry whose date was "31 November" all read as "answered, nothing scheduled".
_earnings_answers() makes the requests of the NEXT report: a half that
answers keeps its answers whatever the other half does. _earnings_read()
reads one answer: it is the request's own and whole only when it is an
earnings list without an error beside it, the symbols it echoes (EODHD
echoes the request's) are the request's, and every entry is an object with
a code of this request and a report date that is a date. Else the codes it
cannot speak for are "failed" - every code of the request, or the one code
whose entry was damaged - while any date that could be read is kept, so a
report that is near still blocks; an entry of a code that was not asked is
given to nobody. A list that is honestly empty is an answer, as it was.
Functions added: _earnings_read, _earnings_answers, _why_failed,
fetch_earnings_report, fetch_event_context_report,
fetch_event_context_report_sync. Removed: 0 (fetch_last_earnings_map and its
_earnings_items_split are main's, byte for byte). Rollback: git revert.

v1.4.0 (2026-11-03) — the next declared dividend's AMOUNT, not only its date.
WHY (3 Nov 2026): Calendar_Events, written 2 Nov 16:28 Riyadh, read
'INDV.US | Next Ex-Div Date 2026-11-03 | Days To ExDiv 1'. The cockpit issued
an INDV.US ticket that morning and the owner bought 95 shares at 17:30. The
dividend was Indivior's 8.13 USD special dividend (declared 17 Sep, about
22 % of the 36.28 close, paid 6 Nov): the price opened ex-dividend at 28.15,
the holding read -20 % and a 30 % US withholding takes about 2.44 USD a share
from a Saudi-resident holder. The date was known; the size never was, so no
reader could tell a 0.7 % quarterly payment from a 22 % special one.
WHAT: new fetch_next_exdiv_detail(symbols, days_ahead) (+ the _sync
wrapper). The same per-symbol EODHD /div/ request as fetch_next_exdiv_map
(from today to the TFB_CALENDAR_DIV_DAYS_AHEAD horizon, KSA skipped, bounded
concurrency, one failed symbol drops only itself) returns, for the EARLIEST
future ex-date: ex_date, amount (the 'value' field, else 'unadjustedValue';
several declarations on that date in one currency are summed), currency
(None when no declaration names one; 'MIXED' with amount None when the same
day carries two currencies, or a declaration with a currency next to one
without - review fix, Codex P2 on PR #905), pay_date, record_date,
declaration_date, period (the payload's label, e.g. Quarterly or Other) and
items (the count summed).
Nothing else changes: fetch_next_exdiv_map, fetch_event_context and every
other function, request and log line are v1.3.2 byte for byte; the only
caller is scripts/run_calendar_sync.py v1.3.0 behind TFB_CAL_DIVIDENDS
(default off). Functions added: _div_amount, _div_detail_of,
fetch_next_exdiv_detail, fetch_next_exdiv_detail_sync. Removed: 0.

v1.3.2 (2026-10-27) — US codes can no longer be starved by foreign codes
EODHD rejects. WHY: the first run with the v1.3.1 split armed (calendar_sync
run 40498374271, 27 Oct 14:45 Riyadh) raised the last-report rows from 3 to
34 of 327, but its step log reads "404 batches split 99 time(s), 200
request(s); EODHD rejected 33 code(s): ...; 42 code(s) dropped at the
request cap 200". The codes are batched in sorted order, so every batch
mixed venues; the 33 rejected codes (13 '.T' Tokyo, 12 '.L' London, 2 '.KL'
Bursa Malaysia, 'IG.MI', and five 'X.IS.US' / 'X.LS.US' codes the shared
normalizer builds for Istanbul and Lisbon) plus 'T82U.SI' spent the whole
budget on splits, and the 42 codes left were never requested - 27 of them
US names from TAK.US to ZTO.US (TSM, TDY, VICI, WTFC, UMBF ...). An offline
replay of the real 327-symbol universe reproduces the line exactly with
'T82U.SI' as the one further unknown code. WHAT (each behind its own gate,
default off = the v1.3.1 requests, results and log lines byte for byte):
- TFB_CALENDAR_VENUE_BATCHES: the earnings batches are built per venue (the
  code's exchange suffix; a code with more than one dot is its own venue),
  US first, so a 404 split never touches a US batch and the request cap can
  only ever fall on foreign codes.
- TFB_CALENDAR_SUFFIX_MAP: the earnings calendar is asked with the exchange
  codes EODHD uses for the venues it rejected: '.L' -> '.LSE' (EODHD
  exchanges API), '.KL' -> '.KLSE', 'X.IS.US' -> 'X.IS', 'X.LS.US' -> 'X.LS';
  answers map back to the ORIGINAL symbol (an answer under the untranslated
  code is accepted too). '.T', '.SI' and 'IG.MI' are left as they are - their
  EODHD codes are not established, so they keep being named in the WARNING
  line, which now also says what was translated. The shared to_eodhd_symbol
  (prices, fundamentals) and the per-symbol ex-dividend path are unchanged.
Additions (0 removed): _venue_batches_enabled, _suffix_map_enabled,
_calendar_code, _earnings_codes, _venue_of, _earnings_batches.

v1.3.1 (2026-10-27) — a 404 batch no longer loses every symbol in it. WHY:
the first armed run of the last-report columns (calendar_sync run
40489000970, 27 Oct 13:30 Riyadh) filled 3 of 327 rows: five of the
last-earnings batches (50 codes each) and the forward batch of the 31
decision symbols answered HTTP 404 for the WHOLE request, so every code in
them was dropped. The forward batch failed the same way on 26 Oct (v1.2.2)
-- the board names' next-earnings dates have been coming from Yahoo
estimates and the sync's prior-row carry instead of EODHD. EODHD answers
404 for the whole /calendar/earnings request when one code in `symbols` is
one it does not know (the failing batches mix venues whose suffixes EODHD
spells differently, e.g. '.L', '.T', '.KL', and a malformed 'AEFES.IS.US').
WHAT (only when TFB_CALENDAR_SPLIT_404 is on/1/true/yes; default off = the
v1.3.0 requests and results byte for byte): a batch that answers 404 is
split in halves and each half retried, recursively, so every code EODHD
accepts is kept; a single code that answers 404 is recorded as rejected;
any other error propagates to the caller's v1.3.0 handling (logged, batch
skipped). Requests per call are capped by TFB_CALENDAR_SPLIT_MAX_CALLS
(default 200, 1..1000), checked before every request: past the cap nothing
more is requested - pending halves and later batches - and their codes are
counted (review fix, Codex P2 on PR #853). One
WARNING line per call names the rejected codes (first 40) and the counts,
so the symbol mapping can be corrected from evidence. Applies to both
batched earnings paths: fetch_earnings_map (forward) and
fetch_last_earnings_map (last report). The ex-dividend path (per symbol)
and the Yahoo fallbacks are unchanged. Additions (0 removed):
_split_404_enabled, _is_http_404, _split_state, _earnings_items_split,
_earnings_split_payload, _log_split_state.

v1.3.0 (2026-10-27) — the most recent PAST earnings report (program register
A4, post-earnings quarantine data lane). WHY: the first funded ticket (FRST.US,
26 Oct 2026) was bought two sessions after a 22% EPS miss (Q3 reported 22 Oct
after the close; -4.1% and -3.7% on heavy volume the next sessions). Every
earnings path in this module looks FORWARD only (d >= today), so the system
could not know a name had just reported, let alone missed. ADDED (pure
addition, nothing existing changes): fetch_last_earnings_map() /
fetch_last_earnings_sync() — one batched EODHD /calendar/earnings call per
TFB_CALENDAR_EARNINGS_CHUNK symbols over [today - TFB_CALENDAR_DAYS_BACK
(default 21, 1..120), today - 1]; per symbol the LATEST report date in that
window plus its EPS surprise % (the payload's 'percent' when numeric, else
(actual - estimate) / |estimate| x 100 when both are numeric and the estimate
is not 0), actual, estimate and before/after-market timing. A same-day report
stays the forward path's business (next earnings = today). KSA symbols are
skipped exactly like the forward path (EODHD has no Saudi coverage); no Yahoo
fallback for past reports in this version. fetch_event_context is untouched,
so track_performance and the v1.1.x calendar sync read byte-identical data.
Consumer: scripts/run_calendar_sync.py v1.2.0 behind TFB_CAL_LAST_REPORT.
Zero functions removed; additions: fetch_last_earnings_map,
fetch_last_earnings_sync, _num.

v1.2.2 — retry Yahoo when either earnings or ex-dividend is missing.
Each event fills independently; existing EODHD dates are never overwritten.
Disabled or unavailable Yahoo fallback remains a no-op.

v1.2.1 — redact credentials from exception diagnostics before logging.
Calendar requests, fallback behavior, and returned event maps are unchanged.

v1.2.0 (over v1.1.0) — get_earnings_dates becomes the earnings tier (Fix F2b):
- EVIDENCE (Render shell, 2026-07-14 ~10:40 UTC, verbatim): Ticker.calendar
  raised YFRateLimitError for BOTH NMM and 2222.SR — the quoteSummary
  endpoint is throttled from the datacenter IP — while, in the SAME
  session, Ticker.get_earnings_dates(limit=8) delivered NMM 2026-08-20
  (cross-confirming EODHD) and 2222.SR 2026-08-04 (Aramco Q2 — the first
  KSA earnings date the platform has ever held). Two defects in v1.1.0:
  (a) it bet earnings on the one Yahoo endpoint that rate-limits here,
  (b) its broad except swallowed the throttle as (None, None), reporting
  "no data" when the truth was "blocked".
- FIX F2b: NEW _yf_earnings_dates_future() — earliest FUTURE date from
  get_earnings_dates (limit 12) — is tried FIRST for earnings;
  _yf_calendar_dates (unchanged) remains for ex-div and as the earnings
  backup. Per-symbol exceptions are now CLASSIFIED: anything whose type
  name contains "RateLimit" increments a throttle counter that the fill
  INFO line discloses ("throttled=N") — a blocked run can never again
  masquerade as an empty one. Both tiers keep the future-only /
  earliest-wins / EODHD-never-overwritten rules.
- Zero functions removed; addition: _yf_earnings_dates_future.
  _yahoo_calendar_one gains the throttle counter; _yf_calendar_dates'
  internal except is NARROWED (rate-limit re-raises, all else still
  degrades to (None, None)) so BOTH tiers classify throttling.

v1.1.0 (over v1.0.1) — Yahoo fallback fills what EODHD leaves blank (Fix F2):
- EVIDENCE (Calendar_Events tab, 2026-07-13 11:28 run): NMM.US carried an
  EMPTY "Next Earnings Date" from EODHD — and every `.SR` symbol carries
  None by design (the documented KSA gap). A blind calendar row means the
  earnings-proximity context the Forward-Looking layer exists for is
  silently absent exactly where the operator holds positions.
- FIX: after the EODHD pass, symbols still missing an earnings date (and,
  in the same pass, an ex-div date) are retried through yfinance's
  Ticker(...).calendar — one bounded-concurrency thread-pool call per
  missing symbol, wrapped in the module timeout. Yahoo COVERS Saudi
  symbols, so the KSA gap now fills too (the skip notice says "trying
  Yahoo fallback"). EODHD stays PRIMARY: a date EODHD supplied is never
  overwritten. Only FUTURE dates are accepted (earliest upcoming wins).
  Yahoo earnings dates are frequently *estimates* — for the intended
  consumers (Days-To-Earnings context, proximity caution flags) an
  estimated date is honest and useful; nothing predictive hangs on it.
- Return shape UNCHANGED ({symbol: {next_earnings_date, next_ex_div_date}})
  so track_performance v6.14.0 and run_calendar_sync read it untouched;
  fallback fills are disclosed in one INFO line with counts + symbols.
- Import-safe: yfinance absent => fallback no-ops with one INFO line.
- GATE SPLIT: fetch_event_context now gates on the layer flag alone
  (_flag_enabled); a missing EODHD key degrades to Yahoo-only instead of
  returning all-None (each source no-ops independently). Flag OFF is
  byte-identical v1.0.1.
- KILL SWITCH: TFB_CAL_YAHOO_FALLBACK=0/false/off/no restores v1.0.1
  byte-identical behaviour (default ON — the live failure class violates
  it). Concurrency reuses TFB_CALENDAR_CONCURRENCY; per-symbol timeout
  reuses TFB_CALENDAR_TIMEOUT_SEC.
- Zero functions removed; additions: _yahoo_fallback_enabled,
  _yahoo_symbol_for_cal, _yf_calendar_dates, _yahoo_calendar_one,
  _yahoo_calendar_fill.

v1.0.1 (over v1.0.0) — token-safe logging + log dedup:
- The __main__ self-test silences httpx request logging (WARNING+): httpx's
  INFO line prints the full request URL INCLUDING api_token, which surfaced
  the key in the 2026-07-05 Render Shell contract check. The provider never
  logs URLs itself; this closes the one path that did.
- KSA-skip notice logs ONCE per fetch_event_context call (INFO); the
  per-endpoint duplicates moved to DEBUG.

WHAT THIS DOES
    Fetches known FUTURE FACTS — never predictions — from the EODHD Calendar /
    Dividends APIs, scoped to the symbols it is given (intended: decision
    symbols = Top_10 + holdings + Market_Leaders, called OFF the request path):
      * next earnings report date per symbol      -> "next_earnings_date"
      * next ex-dividend date per symbol          -> "next_ex_div_date"
      * upcoming IPO listings (market-wide window) -> fetch_ipos()
    The per-symbol keys feed two consumers built earlier the same day:
      * track_performance.py v6.14.0 Signal_History columns
        "Days To Earnings" / "Days To ExDiv" (computed from these dates), and
      * the Daily Brief / cockpit "UPCOMING EVENTS" surfacing (later wiring).

WHY IT IS SHAPED THIS WAY
    * Facts vs signals: earnings/ex-div dates are scheduled events. Using them
      as risk CONTEXT is honest without any backtest, because no directional
      claim is made. Anything predictive built ON these dates (e.g. H-EARN-01
      pre-earnings reliability haircut) stays hypothesis-gated per the
      registry rules — this module supplies dates, nothing more.
    * DEFAULT OFF (TFB_CALENDAR_ENABLED=1 to enable): with the flag unset every
      public function returns an empty result instantly — zero network calls,
      zero behaviour anywhere. Kill-switch discipline, same as
      TFB_EODHD_FX_MAP / TFB_YAHOO_SHARE_CLASS_DASH precedents.
    * KSA GAP, stated honestly: the EODHD All-in-One plan has NO Saudi/Gulf
      coverage, so `.SR` / 4-digit symbols are never sent to EODHD. They are
      returned with both dates = None (uniform shape for callers) and one
      summary log line names them. Saudi earnings/dividend dates need an
      Argaam/Tadawul path in a later build — this module does not fake them.
    * DEFENSIVE PAYLOAD PARSING: EODHD field names are parsed with fallbacks
      ("code"|"symbol", "report_date"|"date"). The `__main__` self-test below
      is the contract check — run it once from Render Shell after enabling and
      the real payload shape is validated before anything is wired to it.
    * FAIL-SAFE: every public function catches everything and returns an empty
      mapping/list with one logged error. A calendar hiccup must never break a
      sync, the tracker, or the brief.

ENV
    EODHD_API_KEY / EODHD_API_TOKEN / EODHD_KEY   (same chain as eodhd_provider)
    EODHD_BASE_URL                    default https://eodhd.com/api
    TFB_CALENDAR_ENABLED              "1" enables (DEFAULT OFF)
    TFB_CALENDAR_TIMEOUT_SEC          per-request timeout   (default 12)
    TFB_CALENDAR_DAYS_AHEAD           earnings look-ahead   (default 45)
    TFB_CALENDAR_DAYS_BACK            v1.3.0 last-report look-back (default 21)
    TFB_CALENDAR_DIV_DAYS_AHEAD       ex-div look-ahead     (default 90)
    TFB_CALENDAR_EARNINGS_CHUNK       symbols per earnings call (default 50)
    TFB_CALENDAR_SPLIT_404            v1.3.1 "on" splits a 404 batch to keep
                                      the codes EODHD accepts (default off)
    TFB_CALENDAR_SPLIT_MAX_CALLS      v1.3.1 request cap per call (default 200)
    TFB_CALENDAR_VENUE_BATCHES        v1.3.2 "on" batches the earnings codes
                                      per venue, US first (default off)
    TFB_CALENDAR_SUFFIX_MAP           v1.3.2 "on" asks the earnings calendar
                                      with EODHD's exchange codes for '.L',
                                      '.KL', '.IS', '.LS' (default off)
    TFB_CALENDAR_CONCURRENCY          parallel dividend calls   (default 4)
    TFB_CAL_YAHOO_FALLBACK            "0" disables the v1.1.0 Yahoo
                                      earnings/ex-div fallback (default ON)

VALIDATE FROM RENDER SHELL (after setting TFB_CALENDAR_ENABLED=1):
    python3 -m core.providers.calendar_provider AAPL MSFT.US 2222.SR
================================================================================
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import json
import logging
import os
import re
import sys
from typing import Any, Dict, List, Optional, Tuple

import httpx

from core.secret_redaction import safe_error_text

try:  # v1.1.0 (Fix F2): optional — fallback no-ops when absent
    import yfinance as _yf  # type: ignore
except Exception:  # pragma: no cover - environment dependent
    _yf = None  # type: ignore

__version__ = "1.6.0"
PROVIDER_NAME = "calendar"

logger = logging.getLogger("core.providers.calendar_provider")

__all__ = [
    "__version__",
    "PROVIDER_NAME",
    "is_enabled",
    "fetch_event_context",
    "fetch_event_context_sync",
    "fetch_earnings_map",
    "fetch_next_exdiv_map",
    "fetch_ipos",
    "fetch_ipos_sync",
    "fetch_last_earnings_map",
    "fetch_last_earnings_sync",
    "fetch_earnings_report",
    "fetch_event_context_report",
    "fetch_event_context_report_sync",
    "fetch_next_exdiv_detail",
    "fetch_next_exdiv_detail_sync",
    "fetch_next_exdiv_report",
]

# ----------------------------------------------------------------------------- #
# Symbol helpers — prefer the canonical normalizer; degrade safely without it
# ----------------------------------------------------------------------------- #
try:  # pragma: no cover - environment dependent
    from core.symbols.normalize import is_ksa as _is_ksa  # type: ignore
    from core.symbols.normalize import to_eodhd_symbol as _to_eodhd  # type: ignore
    from core.symbols.security import explicit_us as _explicit_us, names_asked as _names_asked, request_code as _request_code  # type: ignore
    from core.symbols.security import us_class as _us_class, venue_code as _calendar_code  # type: ignore
except Exception:  # standalone fallback (mirrors eodhd_provider's guard style)
    _KSA_RE = re.compile(r"^\d{4}(\.SR)?$", re.IGNORECASE)

    def _is_ksa(symbol: str) -> bool:  # type: ignore
        s = (symbol or "").strip().upper()
        return s.endswith(".SR") or bool(_KSA_RE.match(s))

    def _to_eodhd(symbol: str, **_: Any) -> str:  # type: ignore
        s = (symbol or "").strip().upper()
        if not s or any(ch in s for ch in "=^/"):
            return s
        return s if "." in s else f"{s}.US"

    def _us_class(symbol: str) -> str:  # type: ignore
        return symbol

    def _explicit_us(symbol: Any) -> bool:  # type: ignore
        return str(symbol or "").strip().upper().endswith(".US")

    def _calendar_code(code: str, says_us: bool = False) -> str:  # type: ignore
        return code

    def _request_code(symbol: Any, venues: bool = True) -> str:  # type: ignore
        return _to_eodhd(symbol)

    def _names_asked(named: Any, code: Any) -> bool:  # type: ignore
        said, asked = (str(x or "").strip().upper().replace("-", ".") for x in (named, code))
        return said in (asked, asked.rpartition(".")[0])


# ----------------------------------------------------------------------------- #
# Env helpers (house pattern)
# ----------------------------------------------------------------------------- #
def _env_str(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def _env_int(name: str, default: int, lo: int = 1, hi: int = 1000) -> int:
    try:
        return max(lo, min(hi, int(_env_str(name, str(default)))))
    except Exception:
        return default


def _api_key() -> str:
    return (
        _env_str("EODHD_API_KEY")
        or _env_str("EODHD_API_TOKEN")
        or _env_str("EODHD_KEY")
    )


def _base_url() -> str:
    return _env_str("EODHD_BASE_URL", "https://eodhd.com/api").rstrip("/")


def _flag_enabled() -> bool:
    """v1.1.0 (Fix F2): the LAYER master flag alone (TFB_CALENDAR_ENABLED).
    is_enabled() below additionally requires the EODHD key — correct for
    the EODHD sub-fetches, but with a Yahoo fallback in the module a
    missing EODHD key must degrade to Yahoo-only, not to nothing. The
    merged fetch_event_context gates on THIS; each source then degrades
    independently (EODHD fetches still no-op without their key)."""
    return _env_str("TFB_CALENDAR_ENABLED", "0").lower() in ("1", "true", "yes", "on")


def is_enabled() -> bool:
    """Gate: TFB_CALENDAR_ENABLED=1 AND an API key present. DEFAULT OFF."""
    if _env_str("TFB_CALENDAR_ENABLED", "0") != "1":
        return False
    if not _api_key():
        logger.warning("[calendar_provider v%s] enabled but EODHD_API_KEY missing "
                       "— returning empty results", __version__)
        return False
    return True


# ----------------------------------------------------------------------------- #
# Small internals
# ----------------------------------------------------------------------------- #
def _today() -> _dt.date:
    return _dt.datetime.now(_dt.timezone.utc).date()



def _iso(d: _dt.date) -> str:
    return d.strftime("%Y-%m-%d")


def _parse_date(raw: Any) -> Optional[_dt.date]:
    s = str(raw or "").strip()[:10]
    if not s:
        return None
    try:
        return _dt.datetime.strptime(s, "%Y-%m-%d").date()
    except Exception:
        return None


def _split_symbols(symbols: List[str]) -> Tuple[Dict[str, str], List[str]]:
    """Return (eodhd_code -> ORIGINAL upper symbol) for non-KSA symbols, plus
    the KSA list (skipped from EODHD by policy — no Saudi coverage)."""
    code_map: Dict[str, str] = {}
    ksa: List[str] = []
    for raw in symbols or []:
        sym = str(raw or "").strip().upper()
        if not sym:
            continue
        if _is_ksa(sym):
            ksa.append(sym)
            continue
        code = _request_code(sym, False)                                     # v1.6.0: by the one rule for the pages' names; a venue of the calendar's own is _earnings_codes()'s
        if code:
            code_map.setdefault(code, sym)
    return code_map, ksa


async def _get_json(client: httpx.AsyncClient, path: str,
                    params: Dict[str, Any]) -> Any:
    """One GET, JSON-decoded. Raises on HTTP error; callers wrap it."""
    p = dict(params)
    p["api_token"] = _api_key()
    p.setdefault("fmt", "json")
    r = await client.get(f"{_base_url()}{path}", params=p)
    r.raise_for_status()
    read = ("earnings", "symbols", "code", "symbol", "ticker", "report_date") if path == "/calendar/earnings" else \
        ("date", "value", "currency") if path.startswith("/div/") else None      # v1.6.0: the fields that the dividend reader reads, by the same rule
    if read is None:
        return r.json()

    # After ChatGPT's review of 49f8b279 (additional hardening): an object of an earnings answer that gives ONE field twice with
    # two values says two things, and a decoder that keeps the last of them lets the order of the fields decide - 12 Nov then
    # 24 Dec cleared, 24 Dec then 12 Nov blocked. Neither value is taken: the field holds a marker which no reader of a code,
    # of a date or of a list accepts - an entry with it is no report (malformed), an answer whose list is given twice is no
    # earnings list (failed: what was known stands). A field that is given twice with the same value is one.
    def once(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for k, v in pairs:
            # P1-4 of 28a1adda: the marker is a TUPLE - no JSON value decodes to one, so nothing can take it for a value of the
            # provider's. (A list did: two "earnings" fields with one object each became a list of two entries, a whole answer.)
            # And a field that the reader reads, written in another case ("Earnings", "Report_Date"), is neither taken for the
            # field nor passed over beside it: it stands in the field's place as a marker too - {"earnings": [], "EARNINGS":
            # [an entry]} is no whole, empty answer.
            if k != k.lower() and k.lower() in read:
                k, v = k.lower(), ("named otherwise", v)
            out[k] = ("given twice", out[k], v) if (k in out and out[k] != v) else v
        return out
    return r.json(object_pairs_hook=once)


def _client() -> httpx.AsyncClient:
    t = float(_env_int("TFB_CALENDAR_TIMEOUT_SEC", 12, lo=3, hi=60))
    return httpx.AsyncClient(
        timeout=httpx.Timeout(t),
        limits=httpx.Limits(max_keepalive_connections=8, max_connections=16),
        headers={"User-Agent": f"TFB-calendar-provider/{__version__}"},
    )


# ----------------------------------------------------------------------------- #
# v1.5.0 - what an earnings answer is, and how a request that gave none went
# ----------------------------------------------------------------------------- #
def _earnings_read(payload: Any, batch: List[str], today: _dt.date,
                   also: Optional[Dict[str, str]] = None,
                   more: Optional[Dict[str, List[str]]] = None) -> Dict[str, Tuple[str, str, str]]:
    """v1.5.0, after ChatGPT's review of 5b57d31b (P1-4, P1-5): what ONE decoded
    /calendar/earnings answer says of each code of the request it answers -
    {code: (outcome, why, earliest upcoming date or '')}. PURE.
    The answer is the request's own and whole only when it is an earnings list
    (bare, or under "earnings") without an error beside it, when the symbols
    it echoes - if it echoes any - are the request's, and when every entry is
    an object with a code of this request and a report date that is a date.
    Then a code with an entry is answered with its date, and a code without
    one is answered: nothing is scheduled in the window.
    Anything else fails, and no failure is an empty answer: an answer that is
    no list, carries an error, echoes other symbols, or holds an entry that is
    no object, names no code or names a code that was not asked, fails every
    code of the request; an entry whose date is no date fails its own code. A
    date that could be read for a code of this request is kept whatever
    failed - a report that is near must still block - and an entry of a code
    that was not asked is given to nobody.
    also: {untranslated code: the code that was asked for it} (v1.3.2).
    After ChatGPT's review of 91494745 (P1-1 to P1-4):
    more, when a dict is handed in, takes {code: every upcoming day read for
    it, earliest first}: the earliest is the date of the answer, and the days
    after it are not thrown away - the earliest may have passed by the time
    the calendar is read.
    The report's day is the entry's "report_date" and nothing else: the
    provider's "date" is the END OF THE FISCAL PERIOD, and an entry without a
    report_date has no report date.
    An outcome is "failed" when the answer could not be had or is not this
    request's (no list, an error beside it, another request's symbols, an
    entry of a code that was not asked), and "malformed" when the answer was
    read and holds something that is no report: an entry whose own day is no
    date or is missing, or whose name fields are damaged beside a readable
    one (its code), or an entry that cannot be given to one code - no
    readable name, names of two codes (every code of the request: whose
    report it is, is not known). A transport outage leaves
    what was known yesterday standing for its time; an unreadable report
    does not - it may be a nearer one.
    An entry with a damaged name field beside readable ones still gives its
    day to the ONE code that the readable names give: that code's report is
    malformed, the answer has failed for the others, and a day that was read
    for an issuer who is not in doubt must still block. Readable names of two
    codes stay unresolved."""
    asked = {c: c for c in batch}
    for raw, cal in (also or {}).items():
        if cal in asked:
            asked.setdefault(raw, cal)
    # a share class is one code whether its ticker is written BRK-B or BRK.B: an entry under the other spelling is that code's own, when
    # no second code of the request reads the same way
    def loose(code: str) -> str:
        head, dot, venue = code.upper().rpartition(".")
        return (head.replace("-", ".") + dot + venue) if dot else code.upper().replace("-", ".")
    spelled: Dict[str, List[str]] = {}
    for c in batch:
        spelled.setdefault(loose(c), []).append(c)
    # a whole code names a security: a ticker (letters, digits, one class sign inside) and, after the last dot, its venue (letters)
    # P1-3 of 28a1adda: ... and no more than ONE class sign, with letters or digits on both sides of it ("QQA..B.US" and
    # "QQA---B.US" are no codes). And a text that is a requested code with its END LEFT OFF - "QQA.B" or "QQA-B" or "QQA" beside
    # a requested QQA.B.US - names no other security, however whole it looks: the class letter is not a venue. Nor does a text
    # that goes on where a requested code ends, or one that has a requested code's letters and digits with the signs set otherwise
    # ("QQAB.US" beside QQA.B.US): whose it is, is not known.
    # P2 of b3b9da28: "a requested code" is a code of THIS request, and an untranslated code that stands for one of them - not a
    # translated alias of another batch (a QQV.L that is asked elsewhere changed what QQA.US's own request said).
    plain = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
    here = list(batch) + [raw for raw, cal in (also or {}).items() if cal in asked]
    exact: Dict[str, set] = {}                     # the exact ticker of each requested code (its code without the venue) -> the securities it names
    for c in here:
        head = c.upper().replace("-", ".").rpartition(".")[0]
        if head:
            exact.setdefault(head, set()).add(loose(asked.get(c, c)))

    def kin(code: str) -> List[str]:
        """The requested codes that the text is cut from, goes on after, or has the letters and digits of."""
        flat, tight, out = code.replace("-", "."), [ch for ch in code if ch in plain], []
        for c in here:
            mine = c.upper().replace("-", ".")
            if mine != flat and (mine.startswith(flat) or flat.startswith(mine)):
                out.append(c)                       # one is the other with its end left off: "QQA.B", "QQA.B.U" beside QQA.B.US
            elif loose(c) != loose(code) and tight and [ch for ch in c.upper() if ch in plain] == tight:
                out.append(c)                       # the same letters and digits, the signs set otherwise: "QQAB.US" beside QQA.B.US
        return out

    def shaped(code: str) -> bool:
        head, dot, venue = code.rpartition(".")
        parts = head.replace("-", ".").split(".")
        if not (bool(dot) and 1 <= len(venue) <= 8 and all(ch in plain[:26] for ch in venue) and 1 <= len(head) <= 14):
            return False
        if not (1 <= len(parts) <= 2 and all(part and all(ch in plain for ch in part) for part in parts)):
            return False
        return not kin(code)

    # P1-1, P1-2 of b3b9da28: a field that was given twice with two values, or under its name in another case, stands in the
    # answer as a marker (a tuple: _get_json). What it holds was SAID, and is contradicted or misnamed: it is no report
    # (malformed - what was known does not clear on), and an adverse day that can still be read inside it is kept.
    def within(value: Any) -> List[Any]:
        """Every value that a marker holds, markers inside it opened; a value that is none, by itself."""
        if not isinstance(value, tuple):
            return [value]
        return [x for part in value[1:] for x in within(part)]

    # ONE BOUNDED EXAMINATION (the reviewer's recommendation on d816c215: "one bounded traversal that keeps the enclosing
    # identities, report dates, contradictions and examination status together"). Every report that the answer holds outside
    # the entries of its earnings list - in the list's place, beside the list, in a list within it, inside an entry, inside
    # a report date - is found by examine(), which keeps with each report the identities around it and the days that are
    # its own, and says whether a bound cut it short.
    #   A REPORT is an object that gives a report date (P1-3 of d8e850a2: "an identifiable report object in the wrong
    #   container" makes the answer malformed, and is read like an entry: its day blocks).
    #   ITS IDENTITIES are handed, all of them and as they were given, to the ONE RESOLVER below - the reading of an entry's
    #   names, which says: one requested security, nobody's, two securities', or a stranger's (the reviewer's recommendation
    #   on 6c6d7cee: "a shared identity resolver that returns a unique security, an absent identity or a conflict. Use that
    #   same result for inheritance, marked names, boxed names and enclosing keys"). They are:
    #     - the names it gives itself (code, symbol, ticker; a name in a marker or in a box opened by the resolver);
    #     - EVERY key above it that is a security's code (P1-3 of 013bbe3c; B of my own review of 6c6d7cee);
    #     - and, when none of its own names is a code, what it INHERITS: the names of the object that it stands inside - of
    #       a report, of a named object, of the answer itself (P1-4 of d816c215; P1-2 of 6c6d7cee). "Field presence alone
    #       cannot decide inheritance": a child with "ticker": null, "", "-", "#N/A" or its parent's own ticker is its
    #       parent's, by the placeholder and own-ticker rules of the resolver. "Only a uniquely resolved parent can pass its
    #       identity down": a parent that names two securities hands both names down, and its unnamed child is nobody's.
    #       "An explicitly identified child can still establish its own identity": one whose own name is a code inherits
    #       nothing.
    #   ITS DAYS are what its report date holds - opened when that is a marker, a list or an object - except what
    #   belongs to a report INSIDE that box: "a nested object containing its own security and report date must retain
    #   its identity" (P1-3 of d816c215). And an IDENTIFIED OBJECT inside a report date - one that gives a name, or stands
    #   under a security's code - is no value of that date, with or without a report date of its own; without one it is a
    #   report of its issuer THAT HAS NO DATE (P1-3 of 6c6d7cee: "the object identifies QQA inside a report-date field and
    #   supplies no valid report date for it. QQA must also be malformed" - its fiscal "date" dates nobody's report).
    #   THE BOUNDS (ruling 2, "apply them consistently across the entire examination, including nested reports and boxed
    #   values"): six containers deep from where an examination starts - the answer, or an entry of its list - 5,000
    #   elements of one list or object, and 20,000 containers in all. Where a bound stopped it, the answer was not read
    #   whole, and clears nothing.
    # (My own review of 6c6d7cee: the marks below were TEXTS, "\x00key" and "\x00days" - keys that a JSON answer can carry. An
    # entry with such a field was taken for one that the examination had found, and the field's values for its days: a near
    # report date was hidden by a field of the answer, and the answer still read as answered. They are objects: no JSON text
    # produces them, and a field of that name in an answer is an unknown field like any other.)
    KEY, DAYS, LENT = object(), object(), object()   # in what examine() found: all its identities; its own days. LENT: an entry named by the answer around it
    NAMES = ("code", "symbol", "ticker")
    looked = [0]                                   # the containers that the examination has entered
    unsearched = [False]                           # ... and whether a bound stopped it

    def is_code(text: Any) -> bool:
        code = text.strip().upper() if isinstance(text, str) else ""
        return bool(code) and (code in asked or len(spelled.get(loose(code), [])) == 1 or shaped(code))

    # A NAME IN A BOX (C of my own review of 6c6d7cee, agreed: "malformed, with all readable identities considered together.
    # Preserve an adverse day for exactly one established security"): a name field that holds a list or an object is no
    # name - and what the box holds was said. What it holds is read with the other names, each value by its role (below):
    # when all that is read names ONE requested security, the report is that security's, malformed, and its day is kept
    # for blocking ({"code": ["QQA.US"], "report_date": near} was nobody's: the day was lost, and the next honest empty
    # answer cleared the name); a second security in the box leaves it nobody's - as beside a name that stands plain.
    # BY ITS ROLE (P1-2 of ac0eff29, ruling 4: "Preserve the structural role of values when reading a boxed name. Recognize
    # explicit identifier fields and security keys. Keep exchange and descriptive metadata separate. Stop borrowing
    # identifiers when entering a separately identified report. Continue to mark the enclosing boxed name malformed."):
    #   - a marker or a LIST in a name field: each of its values, in the role of the field - they are names;
    #   - an OBJECT: a KEY that is a security's code names that security; what its identifier fields (code, symbol, ticker)
    #     hold are names; and of every other field - "value", "exchange", "name" - only a text that is a WHOLE CODE is
    #     taken. An exchange's "US", a company's name, a ticker without its venue under such a field are description: they
    #     neither name the report nor put it in doubt - whatever other security is asked beside it ("adding an unrelated
    #     security to a batch cannot remove QQA's known report": "US" is how USB.US begins, and the ticker of US.US);
    #   - a REPORT inside the box (an object that gives a report date) is no part of the name: it has its own identity and
    #     its own day, and the examination finds it for itself.
    # P1-3 of a23f06d2 ("the resolver still confuses descriptive fields and report boundaries"), both made HERE, in the
    # one reader of a box, and nowhere else:
    #   A. "PRESERVE EXPLICIT DESCRIPTIVE ROLES, particularly company name and exchange." A field that says what the
    #      security is CALLED or WHERE it trades (DESCRIBES, by the letters of its key in any case: "name", "companyName",
    #      "exchange", "Exchange_Code") gives no identity, whatever its text looks like. "JD.com" beside the code JD.US
    #      and the exchange "U.S" have the shape of another country's security: they were taken for a second code, the
    #      report was nobody's, its day was lost, and the next honest empty answer cleared the name. Nothing under such
    #      a field is read as a name. Every OTHER field keeps the rule of a23f06d2: a text that is a whole code is taken,
    #      asked or not ("neither requested nor unrequested conflicting text establishes a clean identity").
    #   B. "GIVE A KEY BELONGING EXCLUSIVELY TO AN INDEPENDENTLY IDENTIFIED CHILD REPORT TO THAT CHILD." A security's key
    #      that stands over nothing but report(s) - a report, a list of them, an object that holds nothing else - is the
    #      label of those reports, which the examination gives them (keys); it is no name of the box. It was added to the
    #      parent's names before the value was seen to be a report: {"value": QQA, "QQB.US": {its own report}} made QQA's
    #      entry "of two codes", and QQA's near day was lost. A key over anything else - an object with content of its
    #      own, a plain value, an empty list - names its security for the box, as before, and a second security there is
    #      still refused ("continue refusing genuine identity conflicts within the same report").
    DESCRIBES = ("name", "description", "exchange", "exchangecode", "market", "venue", "mic", "country", "currency", "type", "sector", "industry")

    def describes(key: Any) -> bool:
        """Whether a field says what a security is called or where it trades: its role is description (A). Every field
        whose key ends in "name" is one (P2-1 of eb40a90f: issuerName, displayName, legalName, as companyName was) -
        the identifier fields (code, symbol, ticker) are no such key, and stay under the rule of conflict."""
        letters = "".join(ch for ch in key.lower() if "a" <= ch <= "z") if isinstance(key, str) else ""
        return letters in DESCRIBES or letters.endswith("name")

    def reports_only(value: Any, depth: int = 0) -> bool:
        """Whether a value is a report, or holds nothing but reports - in a list, a marker or an object (B)."""
        if isinstance(value, dict):
            return "report_date" in value or (0 < len(value) <= 5000 and depth < 6 and all(reports_only(x, depth + 1) for x in value.values()))
        if isinstance(value, (list, tuple)):
            parts = value[1:] if isinstance(value, tuple) else value
            return 0 < len(parts) <= 5000 and depth < 6 and all(reports_only(x, depth + 1) for x in parts)
        return False

    # P1-2 of eb40a90f - B took the parent's SOLE identity: {"code": {"QQA.US": {a report of QQA}}, "report_date": near} named
    # no code at all once its key was the child's alone, and the near day was nobody's. "Retain the sole consistent
    # security key for adverse evidence when the enclosing name has no independently established conflicting identity.
    # Preserve the separation of an independently identified child where the parent already has its own established
    # identity ... a two-stage resolution within the existing resolver. Determine the enclosing identity and the child
    # identities before deciding which keys contribute to each." named() hands such keys to the caller apart (labels),
    # and the ONE resolver decides: first what the report's names establish without them; then, only where they
    # establish no security at all, the labels are its names too.
    def named(value: Any, depth: int = 0, name: bool = True, labels: Optional[List[Any]] = None) -> List[Any]:
        """Every value that a name field holds by its role (name: the role is a name's - else only a whole code is taken).
        labels: takes the keys that stand over nothing but report(s) - the labels of those reports, no names here.
        A calendar day inside a name's list or object is no name (P1-3 of 61ac5169: "cannot supply an issuer identity" -
        ["QQA.US", "2026-09-30"] was of a code and a text that is none, and the entry's near day was nobody's)."""
        if not isinstance(value, (tuple, list, dict)):
            if depth and a_day(value):
                return []
            return [value] if (name or is_code(value)) else []
        if depth > 6 or len(value) > (5001 if isinstance(value, tuple) else 5000):
            unsearched[0] = True                   # the same bounds, the same account
            return []
        if isinstance(value, dict):
            if "report_date" in value:
                return []                          # a report of its own
            out: List[Any] = []
            for k, part in value.items():
                if describes(k):
                    continue                       # what it is called, where it trades: description (A)
                if is_code(k):
                    if not reports_only(part):
                        out.append(k)              # a security's code as a key ...
                    elif labels is not None:
                        labels.append(k)           # ... unless it stands over nothing but report(s) (B): their label
                out += named(part, depth + 1, k in NAMES, labels)
            return out
        return [x for part in (value[1:] if isinstance(value, tuple) else value) for x in named(part, depth + 1, name, labels)]

    def in_box(value: Any) -> bool:
        """Whether a name field stands in a list or an object (also inside a marker)."""
        return isinstance(value, (list, dict)) or (isinstance(value, tuple) and any(in_box(x) for x in value[1:]))

    def names_of(value: Any) -> List[Any]:
        """The names that an object gives itself, each as it was given."""
        return [value[k] for k in NAMES if k in value] if isinstance(value, dict) else []

    def local_ids(given: List[Any]) -> List[Any]:
        """The identities that names establish, as every decision about identity takes them (P1-2 of 61ac5169: "Extract
        the local identity collection, including the sole-label fallback, into one helper. Use it consistently in
        says_a_code(), identified() and the final resolver. Establish the local identities before borrowing an enclosing
        identity"): each name by its role (named) - and, where those establish no security at all, the labels of the
        reports in their boxes too. The last step had the fallback in the resolver alone: an entry named by its sole key
        still BORROWED the name of the answer around it, and an object in another's report date that was named so lent
        its fiscal day to that report."""
        labels: List[Any] = []
        told = [x for g in given for x in named(g, 0, True, labels)]      # (a name in a marker, a list or an object: every value that it holds)
        if labels and not any(is_code(x) for x in told):
            told += list(dict.fromkeys(labels))
        return told

    def says_a_code(value: Any) -> bool:
        """Whether one of an object's own names is a security's code: it is identified by itself, and inherits nothing."""
        return any(is_code(x) for x in local_ids(names_of(value)))

    def identified(value: Any) -> bool:
        """Whether an object gives a name that is a text - plain, in a marker or in a box. An error's own words ({"code": 429,
        "message": ...}) give none: they name nothing and date nothing."""
        return any(isinstance(x, str) and x.strip() for x in local_ids(names_of(value)))

    def a_day(text: Any) -> bool:
        """Whether a text is a calendar day: 2026-09-30, also with a time after it."""
        t = text.strip() if isinstance(text, str) else ""
        return (len(t) >= 10 and t[4] == "-" == t[7] and all(c in "0123456789" for c in t[:4] + t[5:7] + t[8:10])
                and (len(t) == 10 or t[10] in "T ") and _parse_date(t[:10]) is not None)

    def lent(value: Dict[str, Any], around: List[Any]) -> List[Any]:
        """All the identities of an object: its own names - and before them, when none of those is a code, the ones around it."""
        return names_of(value) if says_a_code(value) else list(around) + names_of(value)

    def examine(value: Any, under: Any = None, depth: int = 0, keys: Tuple[str, ...] = (), around: Tuple[Any, ...] = (),
                box: Optional[List[Any]] = None, told: bool = False, quiet: bool = False, seen: Optional[List[bool]] = None) -> List[Any]:
        """Every report that a value holds, each with all its identities (KEY) and its own days (DAYS).
        under: the key that the value stands under; keys: the keys above it that are a security's code; around: the names
        that it inherits - those of the object it stands inside; box: when the value is (part of) a report date, the list
        that takes the values found in it - the days of the report whose date it is; told: it stands under a security's
        code - directly, or through lists (P1-1 of ac0eff29: "keep the enclosing security identity through lists until the
        relevant object is examined"); quiet: it stands inside a NAME's box, where only a report is found - what else
        stands there is the name's, and is read by its role (named); seen: the mark of the nearest object above it inside
        a name's box - set where a calendar day stands in that object, directly or inside its lists (P1-3 of eb40a90f:
        "carry the indication that a calendar day was encountered through the existing bounded traversal, including scalar
        values inside lists")."""
        if not isinstance(value, (tuple, list, dict)):
            if box is not None:
                box.append(value)
            if seen is not None and a_day(value):
                seen[0] = True
            return []
        looked[0] += 1
        if depth > 6 or looked[0] > 20000:
            unsearched[0] = True
            return []
        if len(value) > (5001 if isinstance(value, tuple) else 5000):
            unsearched[0] = True
        parts = list(value.items())[:5000] if isinstance(value, dict) else [(None, x) for x in (value[1:5001] if isinstance(value, tuple) else value[:5000])]
        out: List[Any] = []
        mine_ = tuple(lent(value, list(around))) if isinstance(value, dict) else tuple(around)      # what it is named by, and hands down
        every = list(mine_) + list(dict.fromkeys(keys))
        if isinstance(value, dict) and "report_date" in value:
            report: Dict[Any, Any] = dict(value)
            report[KEY] = every if (every or not isinstance(under, str)) else [under]      # one that nothing names stands for the key it is under
            mine: List[Any] = []                   # the days of this report: what its report date holds, and no other report's
            report[DAYS] = mine
            out.append(report)
            for k, part in parts:
                if k == "report_date":
                    out += examine(part, k, depth + 1, keys, mine_, mine)
                elif isinstance(part, (tuple, list, dict)):
                    in_name = [False] if k in NAMES else None      # (P1-3 of 61ac5169: the mark begins at the name field itself)
                    out += examine(part, k, depth + 1, keys + ((k,) if is_code(k) else ()), mine_, None, is_code(k), k in NAMES, in_name)
                    if in_name is not None and in_name[0]:
                        out.append({KEY: every, DAYS: [None]})      # a calendar day in the report's own name: malformed, and its day is still read
            if not mine:
                mine.append(None)                  # a report date that holds no value of its own
            return out
        if isinstance(value, dict) and depth and not quiet and (told or identified(value)):
            if box is not None:
                box.append(None)
            box = None
            dateless: Dict[Any, Any] = dict(value)
            dateless[KEY], dateless[DAYS] = every, [None]
            out.append(dateless)
        # P1-2 of a23f06d2 ("a fiscal-only report disappears inside a name field"): quiet had hidden EVERY object of a name's
        # box that gave no report date - also {"code": QQA, "date": "2026-09-30"}, under the answer's own "symbol": a report
        # of QQA that says its fiscal day and no day of announcement. "Ordinary identity metadata may remain quiet. A
        # separately identifiable report carrying a fiscal date without an announcement date must still make the answer
        # malformed": in a name's box, an object in which a calendar day stands is such a report - whoever names it. The
        # day dates nobody. I cannot tell a fiscal day from another one: every day there counts. P1-3 of eb40a90f: the day
        # was looked for in the object's own fields alone, and "date": ["2026-09-30"] hid it again - "a list changes
        # whether the distant report obtains replacement authority". The mark is set by this one traversal, in the
        # object's fields and in the lists under them, as deep as it goes (seen).
        mark = [False] if (quiet and isinstance(value, dict) and depth) else seen
        for k, part in parts:
            hush = quiet or (isinstance(value, dict) and k in NAMES)      # a name's box: of what stands in it only a report is found
            if k is not None and is_code(k):
                # under a security's code: what stands there is that security's - an object, or the objects of a list (and of
                # a list within it). Inside a report date it is no value of the date; a day or a list of days there dates
                # nobody, and leaves that security with a report that has no date.
                if box is not None:
                    box.append(None)
                    if not isinstance(part, dict) and not hush:
                        out.append({KEY: list(mine_) + list(dict.fromkeys(keys + (k,))), DAYS: [None]})
                out += examine(part, k, depth + 1, keys + (k,), mine_, None, True, hush, mark)
                continue
            # P1-3 of 61ac5169: "Start the date indication at the outer name container, including a list without an intervening
            # object." "symbol": ["QQA.US", "2026-09-30"] put the day in no object of the box, and nothing was marked. A name
            # field of an object that is itself in no name's box begins a mark of its own, and a day found under it - in no
            # object between - makes that object's answer malformed: a report without a report date, of whom the object names.
            in_name = [False] if (isinstance(value, dict) and k in NAMES and not quiet and isinstance(part, (tuple, list, dict))) else None
            out += examine(part, under if k is None else k, depth + 1, keys, mine_, box, told and k is None, hush, mark if in_name is None else in_name)
            if in_name is not None and in_name[0]:
                out.append({KEY: every, DAYS: [None]})
        if mark is not seen and mark[0]:           # an object of a name's box in which a day stands: a report without a report date
            if box is not None:
                box.append(None)
            marked: Dict[Any, Any] = dict(value)
            marked[KEY], marked[DAYS] = every, [None]
            out.append(marked)
        return out
    astray = "the answer holds a report that is no entry of its earnings list"
    days: Dict[str, List[str]] = {}                # code -> every upcoming day read for it
    own: Dict[str, str] = {}                       # code -> what is wrong with an entry of its own
    whole = ""                                     # what is wrong with the answer as a whole
    entry = ""                                     # ... because of an entry that cannot be given to one code
    items = payload.get("earnings") if isinstance(payload, dict) else payload
    # P1-2 of 6c6d7cee (A): "the answer itself names the security" - {"code": "QQA.US", "earnings": [{"report_date": near}]}.
    # "The ordinary-list path disconnects the entries from the identity of their enclosing object": the names of the answer
    # are what an entry of its list inherits when none of the entry's own names is a code. Such an entry is no entry as the
    # supplier writes one - it is malformed - and its day is its security's, and is kept.
    root = names_of(payload)
    twice = ""                                     # what is wrong with the answer because a field of it is a marker
    examined = False                               # whether the whole answer has been examined already
    if isinstance(items, tuple):
        # P1-1 of b3b9da28: the list was given twice, or under "Earnings" - a detected contradiction is no ordinary failure of the
        # request (a date that was known before must not clear on it). Every entry that any of its values holds is still read:
        # a report that is near blocks.
        twice = "the answer gives its earnings list twice or under another name"
        items = [x for part in within(items) for x in (part if isinstance(part, list) else [part] if isinstance(part, dict) else [])]
    elif not isinstance(items, list):
        # NO list where the list should stand - one report in its place, the reports under their codes, a list under a key,
        # the answer itself a report: the whole answer is examined, the list's place and everything beside it (P1-2 of
        # d816c215: a single report in the list's place did not excuse the search beside it). An object in the list's place
        # that names a code and gives no date is no report either: malformed. An object that names nothing and dates nothing
        # - an error's words - is no list, as before.
        found = examine(payload) if isinstance(payload, dict) else []      # (an object in the list's place that names a code and gives no date: found by it, as a report without a date)
        examined = True
        if found:
            twice = astray
            items = found
    too_much = "the answer is too deep or too long to be read whole"
    if not isinstance(items, list):
        # ("a finite scan may refuse an answer at its limit. Silence cannot clear": an answer without its list that could not
        # be looked through is no ordinary failure either - what was known does not clear on it)
        return {c: (("malformed", too_much, "") if unsearched[0] else ("failed", "not an earnings list", "")) for c in batch}
    if isinstance(payload, dict) and not examined:
        # ... and beside a list that IS there: an empty list, or one with a far date, and the near report under another key of
        # the answer. The list does not answer for what the answer holds beside it.
        beside = examine({k: v for k, v in payload.items() if k != "earnings"})
        if beside:
            twice = twice or astray
            items = list(items) + beside
    if isinstance(payload, dict):
        if any(payload.get(k) for k in payload if str(k).lower() in ("error", "errors", "message")):   # an error object's own words
            whole = "the answer carries an error"
        # P1-7 of a66133c9: the symbols that an answer echoes, when it echoes any, are a text that names this request's codes and no
        # other - a list, a null or another word in that place is not this request's answer
        if "symbols" in payload:
            echo = payload["symbols"]
            if isinstance(echo, tuple):
                twice = twice or "the answer names its symbols twice or under another name"
            elif not isinstance(echo, str) or not echo.strip() or (
                    {x.strip().upper() for x in echo.split(",") if x.strip()} != {c.upper() for c in batch}):
                whole = whole or "the answer is of another request"
    # The entries of the list. An ordinary entry - an object with a name or a report date, and nothing in it to open - is read
    # as it stands: an honest answer is not examined at all, whatever its length. Anything else is examined from itself: an
    # entry that holds a list, an object or a marker (a report inside it; a report date in a box; a field given twice), and an
    # element that is no entry (a list in the list, an object around the report).
    flat: List[Any] = []

    def by_the_answer(one: Dict[Any, Any]) -> Dict[Any, Any]:
        """An entry none of whose own names is a code, in an answer that gives names itself: it has the answer's."""
        if not root or says_a_code(one):
            return one
        one = dict(one)
        one[KEY], one[LENT] = lent(one, root), True
        return one
    for it in items:
        if isinstance(it, dict) and DAYS in it:
            flat.append(it)                        # found by the examination above
            continue
        entry_like = isinstance(it, dict) and ("report_date" in it or any(k in it for k in NAMES))
        if entry_like and not any(isinstance(v, (tuple, list, dict)) for v in it.values()):
            flat.append(by_the_answer(it))
            continue
        found = examine(it, None, 0, (), tuple(root))
        if entry_like:
            if "report_date" in it and found:
                first, found = found[0], found[1:]  # the entry itself, with the days of its own report date
                if root and not says_a_code(it):
                    first[LENT] = True
            else:
                first = by_the_answer(it)
            flat.append(first)
        elif not found:
            flat.append(it)
        if found:
            twice = twice or astray
            flat.extend(found)
    items = flat
    for it in items:
        # every name that an entry gives itself - code, symbol, ticker - must be a text and must be ONE code of this request: an entry
        # that says QQB in one field and QQA in another is the report of neither
        # (P2 of da2b4d5e: a name field that is THERE and holds a null, an empty text or anything that is no text is no name - it is not skipped)
        # (all the identities of what the examination found are with it; an ordinary entry has the names it gives itself)
        given = (list(it[KEY]) if KEY in it else names_of(it)) if isinstance(it, dict) else []
        # P1-2 of b3b9da28, refined by P1-2 of d8e850a2: a name that was given twice, or under its field's name in another case
        # ("Ticker"), is no name that can be relied on - and what it holds was said. Every value of it is read with the other
        # names: when all that can be read name ONE requested security, the entry is that security's - malformed, and its day
        # is kept for blocking; when they conflict, it is nobody's, and the doubt is the whole request's.
        marked = any(isinstance(g, tuple) for g in given)
        told = local_ids(given)                     # (P1-2 of eb40a90f and of 61ac5169: the one collection, with the sole label of a box's reports)
        names = [n for n in told if isinstance(n, str) and n.strip()]
        if not names:
            entry = entry or "the answer holds an entry that names no code"
            continue
        damaged = len(names) != len(told) or any(in_box(g) for g in given)   # P1-3 of 91494745: a name field beside the readable one(s) is null, empty or no text - or stands in a box
        if damaged:
            whole = whole or "the answer holds an entry with a name that is no name"
        found: set = set()                          # whose the entry is, by each name that is a code: a requested code, or (None, another security's)
        texts: List[str] = []                       # the names that are no code
        for n in names:
            code = n.strip().upper()
            one = asked.get(code)
            if one is None and len(spelled.get(loose(code), [])) == 1:
                one = spelled[loose(code)][0]
            if one is not None:
                found.add(one)
            elif shaped(code):
                found.add((None, loose(code)))      # a code that was not asked: by its own spelling
            else:
                texts.append(code)                  # P1-3 of 49f8b279: "QQA", "QQA.", "-", "#N/A" name no security at all
        whose = {loose(x) if isinstance(x, str) else x[1] for x in found}
        mines = sorted(x for x in found if isinstance(x, str))
        if not found:
            # A text that is no code cannot show that the report is ANOTHER issuer's, and nothing else of the entry says whose
            # it is. The entry is nobody's: it is no report (malformed), and what was known before it does not clear on. Only a
            # whole code of a security that was not asked - a ticker and its venue - is a stranger's.
            entry = entry or "the answer holds an entry whose issuer cannot be told"
            continue
        # Ruling 1 on d8e850a2, and its P1-1: of the names that are no code, two kinds say nothing against the entry's readable
        # code and are MISSING VALUES, as a null is - an explicit placeholder ("-", "#N/A"), and the code's OWN TICKER without
        # its venue (QQA beside QQA.US; QQA-B beside QQA.B.US). The own ticker is told FIRST: that QQA is also the beginning of
        # another requested code, QQAB.US, does not overrule that it is this code's very ticker. Any other text may name
        # another security: where it is cut from another requested code, the entry names two; else its issuer cannot be told.
        # P1-1 of 013bbe3c (ruling 3): "resolve exact requested tickers first". A text that is the exact ticker of a requested
        # code names THAT code's security - NA beside the code QQA.US, with NA.US asked, is a second security and no missing
        # value. A placeholder is recognized literally, by a sign that no ticker holds ("#N/A", "N/A", "-"): NA, NAN and N-A
        # are tickers' own shapes, and such a text that is no requested ticker is other text.
        tickers = {(x if isinstance(x, str) else x[1]).upper().replace("-", ".").rpartition(".")[0] for x in found}
        named_ = {sec for t in texts for sec in exact.get(t.replace("-", "."), ())}      # the securities whose exact ticker a text is
        odd = [t for t in texts if t.replace("-", ".") not in exact and t.replace("-", ".") not in tickers and not (
            not any(ch in plain for ch in t)
            or (any(ch not in plain + ".-" for ch in t) and "".join(ch for ch in t if ch in plain) in ("NA", "NAN", "NULL", "NONE", "NIL")))]
        leans = named_ | {loose(asked.get(c, c)) for t in odd for c in kin(t)}      # the requested securities that a text names, is cut from or has the letters of
        if len(whose) != 1 or (leans - whose):
            # P1-5 of ab5c4d2e: an entry that names TWO securities is the report of neither - whether both are codes of this request
            # or one of them is a stranger. It is no report (malformed), not another request's answer: what was known before it does
            # not clear on. Only an entry whose every name is ONE code that was not asked is unambiguously a stranger's.
            # (P1-2 of b3b9da28: and so is an entry whose second name is a text cut from ANOTHER requested code - "QQB" beside
            # the code QQA.US, with QQB.US asked.)
            entry = entry or "the answer holds an entry whose names are of two codes"
            continue
        if odd:
            entry = entry or "the answer holds an entry whose issuer cannot be told"
            continue
        # (P2 of 28a1adda: the two spellings of ONE share class, both asked and both named by one entry, are one security - its
        # report is given to each of them, and is not thrown away as a contradiction.)
        if not mines:
            # (... also with a missing value beside it - a null, a blank, "-", "#N/A": the same either way)
            whole = whole or "the answer holds a code that was not asked"      # its issuer is known, and is not this request's: the answer is not this request's own
            continue
        # P1-2 of b3b9da28: "explicit missing-value placeholders" are missing values. A second name that is a placeholder or the
        # code's own ticker is a name that is no name, as a null or an empty one is: the issuer is not in doubt, the report is
        # this code's, it is malformed, and ITS DAY IS READ. (It was given to nobody: the day was lost, and the next whole,
        # empty answer let the name be bought before its report.) So is a name that was marked, when all names agree.
        borrowed = isinstance(it, dict) and LENT in it      # (P1-2 of 6c6d7cee, A: named by the answer around it, not by itself)
        if damaged or texts or marked or borrowed:  # its issuer is not in doubt: the report is this code's, it is malformed, and its day is still read (it must block)
            amiss = ("the answer holds an entry with a name that is %s" % ("given twice or under another name" if marked else "no name")
                     if (damaged or texts or marked) else "the answer names an entry of its list outside the entry")
            whole = whole or amiss
            for mine in mines:
                own.setdefault(mine, amiss)
        # P1-2 of 91494745 (ruling 8): the report's day is "report_date". The provider's "date" is the fiscal period's end and is
        # never read in its place; an entry without the field has no report date.
        raw_date = it.get("report_date") if "report_date" in it else None
        said = []                                   # every day that the entry's report date says: one - or, of a date that was given twice, each that is a date
        # (a report date that stands in a list or an object is no report date - and a day that can be read in it is kept, as in a
        # marker: "preserve unambiguously readable adverse dates for blocking". Its values were taken by the one examination)
        boxed = isinstance(raw_date, (list, dict))
        for one in (it[DAYS] if DAYS in it else [None] if boxed else within(raw_date)):
            t = one.strip() if isinstance(one, str) else ""                 # the whole text is one date, YYYY-MM-DD: "2026-12-24x" is none
            d = _parse_date(t) if (len(t) == 10 and t[4] == "-" == t[7] and all(c in "0123456789" for c in t[:4] + t[5:7] + t[8:])) else None
            said.append(d)
        if isinstance(raw_date, tuple) or boxed or None in said:
            # (P1-1 of b3b9da28: a date that was given twice, or under "Report_Date", is no report date - and each day that can be
            # read in it is still kept for the code: the issuer is not in doubt, and the nearer of two days must block.)
            for mine in mines:
                own.setdefault(mine, "its report date is given twice or under another name" if isinstance(raw_date, tuple) else
                               "its report date is not a date" if "report_date" in it else "it has no report date")
        for d in said:
            if d is None or d < today:
                continue
            for mine in mines:
                if _iso(d) not in days.setdefault(mine, []):
                    days[mine].append(_iso(d))
    if unsearched[0]:
        twice = twice or too_much
    for c in days:
        days[c].sort()
    if more is not None:
        more.update({c: list(v) for c, v in days.items()})
    first = {c: v[0] for c, v in days.items() if v}   # the EARLIEST upcoming
    return {c: (("malformed", twice or entry or own[c], first.get(c, "")) if (twice or entry or c in own)      # the stricter word first: an unreadable report beside a failure is still one
                else ("failed", whole, first.get(c, "")) if whole
                else ("answered", "", first.get(c, ""))) for c in batch}


def _why_failed(exc: BaseException) -> str:
    """A request's failure in words that hold no address, key or payload:
    its HTTP status, 'timeout', 'not an earnings list', else the error's
    class name. PURE."""
    code = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(code, int):
        return "HTTP %d" % code
    name = type(exc).__name__
    if "timeout" in name.lower():
        return "timeout"
    if isinstance(exc, ValueError):
        return "not an earnings list"
    return name


# ----------------------------------------------------------------------------- #
# v1.3.1 - a 404 batch is split so the codes EODHD accepts are kept
# ----------------------------------------------------------------------------- #
def _split_404_enabled() -> bool:
    """TFB_CALENDAR_SPLIT_404 = on|1|true|yes (any case). Default off."""
    return _env_str("TFB_CALENDAR_SPLIT_404").lower() in ("on", "1", "true", "yes")


def _is_http_404(exc: BaseException) -> bool:
    """True for an HTTP 404 answer (httpx.HTTPStatusError or any exception
    carrying a response whose status_code is 404)."""
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) == 404


def _split_state() -> Dict[str, Any]:
    return {"calls": 0, "rejected": [], "capped": 0, "split": 0,
            "cap": _env_int("TFB_CALENDAR_SPLIT_MAX_CALLS", 200, lo=1, hi=1000)}


async def _earnings_answers(client: httpx.AsyncClient, base: Dict[str, Any],
                            batch: List[str], state: Optional[Dict[str, Any]], today: _dt.date,
                            also: Optional[Dict[str, str]] = None,
                            more: Optional[Dict[str, List[str]]] = None
                            ) -> Dict[str, Tuple[str, str, str]]:
    """v1.5.0 (P1-4 of 5b57d31b): what the provider says of each code of
    `batch` - {code: (outcome, why, date or '')} - by one request, or, with
    the 404 split on (`state`), by the requests of its halves. EACH REQUEST
    ANSWERS FOR ITS OWN CODES ALONE: a half that answers keeps its answers
    when the other half fails, and a half that fails fails no code but its
    own. An HTTP 404 on more than one code splits the batch in halves (EODHD
    answers 404 for the WHOLE request when it does not know one code); a
    single code that answers 404 is rejected. The budget is checked BEFORE
    every request (Codex P2 on PR #853): past state['cap'] no further request
    is made, and its codes are not asked."""
    if state is not None:
        if state["calls"] >= state["cap"]:
            state["capped"] += len(batch)
            return {c: ("not asked", "the run's request limit was reached", "") for c in batch}
        state["calls"] += 1
    params = dict(base)
    params["symbols"] = ",".join(batch)
    try:
        payload = await _get_json(client, "/calendar/earnings", params)
    except Exception as e:
        if state is not None and _is_http_404(e):
            if len(batch) == 1:
                state["rejected"].append(batch[0])
                return {batch[0]: ("rejected", "the provider does not know its code", "")}
            state["split"] += 1
            mid = len(batch) // 2
            out = await _earnings_answers(client, base, batch[:mid], state, today, also, more)
            out.update(await _earnings_answers(client, base, batch[mid:], state, today, also, more))
            return out
        logger.error("[calendar_provider v%s] earnings batch failed "
                     "(%d syms): %s", __version__, len(batch),
                     safe_error_text(e, secret_values=(_api_key(),)))
        return {c: ("failed", _why_failed(e), "") for c in batch}
    got = _earnings_read(payload, batch, today, also, more)
    bad = sorted({why for outcome, why, _d in got.values() if outcome in ("failed", "malformed")})
    if bad:
        logger.error("[calendar_provider v%s] earnings answer not whole for %d of %d code(s): %s",
                     __version__, sum(1 for o, _w, _d in got.values() if o in ("failed", "malformed")), len(batch), "; ".join(bad))
    return got


async def _earnings_items_split(client: httpx.AsyncClient, base: Dict[str, Any],
                                batch: List[str], state: Dict[str, Any]) -> List[Any]:
    """The /calendar/earnings items for `batch` (params `base` + symbols). An
    HTTP 404 on more than one code splits the batch in halves (EODHD answers
    404 for the WHOLE request when it does not know one code); a single code
    that answers 404 is recorded in state['rejected']. Any other error
    propagates. The budget is checked BEFORE every request (review fix, Codex
    P2 on PR #853): once state['cap'] requests were made in this call, no
    further request is issued - pending halves and later batches alike - and
    their codes are counted in state['capped']."""
    if state["calls"] >= state["cap"]:
        state["capped"] += len(batch)
        return []
    state["calls"] += 1
    params = dict(base)
    params["symbols"] = ",".join(batch)
    try:
        payload = await _get_json(client, "/calendar/earnings", params)
    except Exception as e:
        if not _is_http_404(e):
            raise
        if len(batch) == 1:
            state["rejected"].append(batch[0])
            return []
        state["split"] += 1
        mid = len(batch) // 2
        left = await _earnings_items_split(client, base, batch[:mid], state)
        right = await _earnings_items_split(client, base, batch[mid:], state)
        return left + right
    items = payload.get("earnings") if isinstance(payload, dict) else payload
    return list(items) if isinstance(items, list) else []      # (a field that was given twice is a marker, not a list: _get_json)


async def _earnings_split_payload(client: httpx.AsyncClient, base: Dict[str, Any],
                                  batch: List[str], state: Dict[str, Any]) -> Dict[str, Any]:
    """_earnings_items_split shaped like the endpoint's own payload, so the
    callers' item loop is the v1.3.0 code."""
    return {"earnings": await _earnings_items_split(client, base, batch, state)}


def _log_split_state(label: str, state: Dict[str, Any]) -> None:
    """One WARNING line per call when a 404 split happened (no line when the
    gate is off or nothing answered 404)."""
    if not state["split"] and not state["rejected"] and not state["capped"]:
        return
    rej = state["rejected"]
    logger.warning("[calendar_provider v%s] %s: 404 batches split %d time(s), "
                   "%d request(s); EODHD rejected %d code(s)%s%s%s", __version__,
                   label, state["split"], state["calls"], len(rej),
                   (": " + ", ".join(rej[:40]) + (" ..." if len(rej) > 40 else "")) if rej else "",
                   ("; %d code(s) dropped at the request cap %d" % (state["capped"], state["cap"]))
                   if state["capped"] else "",
                   ("; sent as EODHD exchange codes: " + state["translated"])   # v1.3.2
                   if state.get("translated") else "")


# ----------------------------------------------------------------------------- #
# v1.3.2 - venue batches (US first) and EODHD's exchange codes for the venues
# it rejected on 27 Oct
# ----------------------------------------------------------------------------- #
def _venue_batches_enabled() -> bool:
    """TFB_CALENDAR_VENUE_BATCHES = on|1|true|yes (any case). Default off."""
    return _env_str("TFB_CALENDAR_VENUE_BATCHES").lower() in ("on", "1", "true", "yes")


def _suffix_map_enabled() -> bool:
    """TFB_CALENDAR_SUFFIX_MAP = on|1|true|yes (any case). Default off."""
    return _env_str("TFB_CALENDAR_SUFFIX_MAP").lower() in ("on", "1", "true", "yes")


def _earnings_codes(code_map: Dict[str, str]
                    ) -> Tuple[Dict[str, str], Dict[str, str], str]:
    """(code to request -> ORIGINAL symbol, untranslated code -> ORIGINAL
    symbol, one-line summary of what was translated). With
    TFB_CALENDAR_SUFFIX_MAP off: (code_map itself, {}, '') - the v1.3.1
    requests."""
    if not _suffix_map_enabled():
        return code_map, {}, ""
    out: Dict[str, str] = {}
    alias: Dict[str, str] = {}
    counts: Dict[str, int] = {}
    for code, orig in code_map.items():
        cal = _calendar_code(code, _explicit_us(orig))                       # (P1-4 of 013bbe3c)
        if cal != code:
            alias.setdefault(code, orig)
            rule = code.split(".", 1)[1] + "->" + cal.split(".", 1)[1]
            counts[rule] = counts.get(rule, 0) + 1
        out.setdefault(cal, orig)
    return out, alias, ", ".join("%s x%d" % (k, counts[k]) for k in sorted(counts))


def _venue_of(code: str) -> str:
    """The venue a code is batched with: its exchange suffix ('US', 'LSE',
    'T' ...); a code with more than one dot ('X.IS.US', 'BRK.B.US') is a
    venue of its own, so it can never sit in a US batch. PURE."""
    parts = code.split(".")
    if len(parts) == 2:
        return parts[1]
    return "*" + ".".join(parts[1:])


def _earnings_batches(codes: List[str], chunk: int) -> List[List[str]]:
    """The /calendar/earnings batches for the sorted `codes`. With
    TFB_CALENDAR_VENUE_BATCHES off: consecutive slices of `chunk` (v1.3.1).
    On: one venue per batch, US first, then the other venues in code order
    (multi-dot venues last); each venue sliced by `chunk`."""
    if not _venue_batches_enabled():
        return [codes[i:i + chunk] for i in range(0, len(codes), chunk)]
    groups: Dict[str, List[str]] = {}
    for c in codes:
        groups.setdefault(_venue_of(c), []).append(c)
    out: List[List[str]] = []
    for v in sorted(groups, key=lambda v: (v != "US", v.startswith("*"), v)):
        g = groups[v]
        out.extend(g[i:i + chunk] for i in range(0, len(g), chunk))
    return out


# ----------------------------------------------------------------------------- #
# Earnings calendar (batched: chunks of symbols per request)
# ----------------------------------------------------------------------------- #
async def fetch_earnings_report(symbols: List[str],
                                days_ahead: Optional[int] = None,
                                today: Optional[_dt.date] = None
                                ) -> Tuple[Dict[str, str], Dict[str, Dict[str, str]]]:
    """v1.5.0: (dates, asked). dates: {ORIGINAL_SYMBOL: 'YYYY-MM-DD' next
    earnings date} - empty when disabled, on any error, or for symbols with
    nothing scheduled in the window. asked: {ORIGINAL_SYMBOL: {"outcome":
    "answered" | "failed" | "malformed" | "rejected" | "not covered" | "not asked", "why": words}} for every
    symbol given, so a failure can never read as an empty answer. "not
    covered": the provider has no code for the symbol, or no coverage of its
    market - no run can answer for it. A symbol may carry a date AND a failed
    or malformed outcome: its answer was damaged and a date could still be
    read from it - the date must block, the answer clears nothing. A symbol
    with more than one upcoming report also has "then": every day after
    its date, earliest first (P1-1 of 91494745, P1-1 of ab5c4d2e)."""
    syms = [str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()]
    asked: Dict[str, Dict[str, str]] = {}

    def rest(outcome: str, why: str) -> None:
        for s in syms:
            asked.setdefault(s, {"outcome": outcome, "why": why})

    if not is_enabled():
        rest("not asked", "the provider is switched off or has no key")
        return {}, asked
    try:
        code_map, ksa = _split_symbols(symbols)
        if ksa:
            logger.debug("[calendar_provider v%s] KSA symbols skipped "
                         "(EODHD has no Saudi coverage): %s",
                         __version__, ",".join(sorted(ksa)))
            for s in ksa:
                asked[s] = {"outcome": "not covered", "why": "the provider does not cover the Saudi market"}
        if not code_map:
            rest("not covered", "it has no code at the provider")
            return {}, asked
        today = today or _today()              # ONE CLOCK: the caller's day when it hands one in (fetch_event_context_report)
        horizon = _iso(today + _dt.timedelta(
            days=days_ahead or _env_int("TFB_CALENDAR_DAYS_AHEAD", 45, hi=365)))
        chunk = _env_int("TFB_CALENDAR_EARNINGS_CHUNK", 50, lo=1, hi=200)
        # P1-3 of ChatGPT's review of b3b9da28: SEVERAL symbols of the pages may be one request - QQA and QQA.US, QQA.B and
        # QQA.B.US, QQV.L and QQV.LSE under the suffix map. The maps below keep ONE original for a request's code (the first that
        # was harvested); the others had no word of the provider's at all, read as "not covered", and were answered by the
        # fallback alone - the order of the harvest decided whether a name was bought before its report. Every symbol that the
        # same request is made for is bound to that request's answer: its outcome, its date and the days after it.
        first_code = {orig: code for code, orig in code_map.items()}
        for s in syms:
            if s not in first_code and s not in ksa:
                for code, orig in _split_symbols([s])[0].items():
                    if orig == s:                        # its own code - the one another symbol of the pages was asked under
                        first_code[s] = code
        code_map, alias, translated = _earnings_codes(code_map)   # v1.3.2 (off: unchanged)
        shares: Dict[str, List[str]] = {}                # the request's code -> every symbol that it is asked for, as they were given
        for s in syms:
            if s in first_code:
                # P1-4 of 013bbe3c: a symbol that says ".US" itself (QQA.IS.US) and one to which the normalizer appends it
                # (QQA.IS) share a normalized code and are two requests under the suffix map - each is asked under its own
                mine = _calendar_code(first_code[s], str(s or "").strip().upper().endswith(".US")) if _suffix_map_enabled() else first_code[s]
                if mine not in code_map:
                    code_map[mine] = s
                    if mine != first_code[s]:
                        alias.setdefault(first_code[s], s)
                shares.setdefault(mine, []).append(s)
        codes = sorted(code_map)
        out: Dict[str, str] = {}
        every: Dict[str, List[str]] = {}                 # v1.5.0 (P1-1 of 91494745): symbol -> every upcoming day that was read for it
        how: Dict[str, Tuple[str, str]] = {}             # v1.5.0: request code -> (outcome, why)
        split_on = _split_404_enabled()                  # v1.3.1
        state = _split_state() if split_on else {}
        if split_on and translated:                      # v1.3.2: named in the WARNING line
            state["translated"] = translated
        # (P1-1 of d816c215: ... unless that code is itself asked in this run - QQA.IS.US, which the page wrote, beside the
        # listing QQA.IS: "an untranslated alias that is itself a distinct requested security cannot establish replacement
        # authority for another security". In the listing's answer it is a code that names another security.)
        # (P1-1 of 6c6d7cee: "the exclusion checks literal request codes. Elsewhere the calendar correctly treats dash and dot
        # as equivalent class spellings" - QQA-IS.US, asked beside the listing QQA.IS, is the security that the listing's
        # untranslated code QQA.IS.US names. "Exclude untranslated aliases by the normalized security identity of every request
        # made in the run, before separating venue batches.")
        def _security(c: str) -> str:
            head, dot, venue = c.upper().rpartition(".")
            return (head.replace("-", ".") + dot + venue) if dot else c.upper().replace("-", ".")
        requested = {_security(c) for c in code_map}
        also = {raw: _calendar_code(raw) for raw in alias if _security(raw) not in requested}   # v1.3.2: an answer may name the untranslated code
        async with _client() as client:
            for batch in _earnings_batches(codes, chunk):    # v1.3.2 (off: the v1.3.1 slices)
                # v1.5.0 (P1-4, P1-5 of 5b57d31b): each request answers for its own codes alone, and an
                # answer is read whole or it has failed (_earnings_answers, _earnings_read)
                seen: Dict[str, List[str]] = {}
                got = await _earnings_answers(client, {"from": _iso(today), "to": horizon}, batch,
                                              state if split_on else None, today, also, seen)
                for code in batch:
                    outcome, why, date = got.get(code, ("not asked", "no request held its code", ""))
                    how[code] = (outcome, why)
                    orig = code_map.get(code)
                    if orig and date:                     # the EARLIEST upcoming, also of an answer that failed: it must still block
                        prev = _parse_date(out.get(orig))
                        if prev is None or _parse_date(date) < prev:
                            out[orig] = date
                    if orig:                              # P1-1 of 91494745: and the days after it
                        every[orig] = sorted(set(every.get(orig, [])) | set(seen.get(code, [])) | ({date} if date else set()))
        if split_on:
            _log_split_state("earnings", state)
        for code, orig in code_map.items():
            outcome, why = how.get(code, ("not asked", "no request held its code"))
            later = [d for d in every.get(orig, []) if d > out.get(orig, "")] if out.get(orig) else []
            for s in [orig] + [x for x in shares.get(code, []) if x != orig]:      # (P1-3 of b3b9da28: every symbol of this request)
                asked[s] = {"outcome": outcome, "why": why}
                if out.get(orig):
                    out[s] = out[orig]
                if later:                                 # EVERY report after the first (P1-1 of ab5c4d2e): a calendar is read over two midnights, and runs fail on successive days
                    asked[s]["then"] = list(later)
        rest("not covered", "it has no code at the provider")
        return out, asked
    except Exception as e:  # blanket: a calendar hiccup must never propagate
        logger.error("[calendar_provider v%s] fetch_earnings_map failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        why = _why_failed(e)
        return {}, {s: {"outcome": "failed", "why": why} for s in syms}


def request_code(symbol: str) -> str:
    """The code under which the earnings calendar is asked about a symbol of
    the pages - '' for one that it is not asked about (no symbol; a Saudi
    name keeps its own code). QQA and QQA.US, QQA.B and QQA.B.US, and - under
    the suffix map - QQV.L and QQV.LSE are ONE request (P1-3 of ChatGPT's
    review of b3b9da28): the calendar's run holds what it knows by this code,
    so that the order of the harvest decides nothing. PURE but for the
    suffix map's switch."""
    return _request_code(symbol, _suffix_map_enabled())


async def fetch_earnings_map(symbols: List[str],
                             days_ahead: Optional[int] = None) -> Dict[str, str]:
    """{ORIGINAL_SYMBOL: 'YYYY-MM-DD' next earnings date}. Empty when disabled,
    on any error, or for symbols with nothing scheduled in the window.
    v1.5.0: fetch_earnings_report's dates - how the requests went is its
    second value."""
    return (await fetch_earnings_report(symbols, days_ahead))[0]


# ----------------------------------------------------------------------------- #
def _num(raw: Any) -> Optional[float]:
    """Finite float or None (bools, blanks and text are not numbers)."""
    if raw is None or isinstance(raw, bool):
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


async def fetch_last_earnings_map(symbols: List[str],
                                  days_back: Optional[int] = None
                                  ) -> Dict[str, Dict[str, Any]]:
    """{ORIGINAL_SYMBOL: {"last_earnings_date": 'YYYY-MM-DD',
    "eps_surprise_pct": float|None, "eps_actual": float|None,
    "eps_estimate": float|None, "report_timing": str|None}} for the LATEST
    report in [today - days_back, today - 1]. Empty when disabled, on any
    error, or for symbols with no report in the window. KSA symbols skipped
    (no EODHD coverage)."""
    if not is_enabled():
        return {}
    try:
        code_map, _ksa = _split_symbols(symbols)
        if not code_map:
            return {}
        today = _today()
        back = days_back or _env_int("TFB_CALENDAR_DAYS_BACK", 21, lo=1, hi=120)
        start = today - _dt.timedelta(days=back)
        end = today - _dt.timedelta(days=1)
        chunk = _env_int("TFB_CALENDAR_EARNINGS_CHUNK", 50, lo=1, hi=200)
        code_map, alias, translated = _earnings_codes(code_map)   # v1.3.2 (off: unchanged)
        codes = sorted(code_map)
        out: Dict[str, Dict[str, Any]] = {}
        split_on = _split_404_enabled()                  # v1.3.1
        state = _split_state() if split_on else {}
        if split_on and translated:                      # v1.3.2: named in the WARNING line
            state["translated"] = translated
        async with _client() as client:
            for batch in _earnings_batches(codes, chunk):    # v1.3.2 (off: the v1.3.1 slices)
                try:
                    if split_on:                         # v1.3.1: a 404 batch is split
                        payload = await _earnings_split_payload(
                            client, {"from": _iso(start), "to": _iso(end)}, batch, state)
                    else:
                        payload = await _get_json(client, "/calendar/earnings", {
                            "from": _iso(start), "to": _iso(end),
                            "symbols": ",".join(batch),
                        })
                except Exception as e:
                    logger.error("[calendar_provider v%s] last-earnings batch "
                                 "failed (%d syms): %s", __version__, len(batch),
                                 safe_error_text(e, secret_values=(_api_key(),)))
                    continue
                items = payload.get("earnings") if isinstance(payload, dict) else payload
                for it in (items if isinstance(items, list) else []):      # (a field that was given twice is a marker, not a list: _get_json)
                    if not isinstance(it, dict):
                        continue
                    code = str(it.get("code") or it.get("symbol") or "").strip().upper()
                    d = _parse_date(it.get("report_date") or it.get("date"))
                    orig = code_map.get(code) or alias.get(code)   # v1.3.2: alias {} when off
                    if not orig or d is None or d < start or d > end:
                        continue
                    prev = _parse_date((out.get(orig) or {}).get("last_earnings_date"))
                    if prev is not None and d <= prev:   # keep the LATEST report
                        continue
                    actual, estimate = _num(it.get("actual")), _num(it.get("estimate"))
                    surprise = _num(it.get("percent"))
                    if surprise is None and actual is not None and estimate:
                        surprise = (actual - estimate) / abs(estimate) * 100.0
                    timing = str(it.get("before_after_market") or "").strip() or None
                    out[orig] = {
                        "last_earnings_date": _iso(d),
                        "eps_surprise_pct": (round(surprise, 1)
                                             if surprise is not None else None),
                        "eps_actual": actual,
                        "eps_estimate": estimate,
                        "report_timing": timing,
                    }
        if split_on:
            _log_split_state("last-earnings", state)
        return out
    except Exception as e:  # blanket: a calendar hiccup must never propagate
        logger.error("[calendar_provider v%s] fetch_last_earnings_map failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        return {}


# ----------------------------------------------------------------------------- #
# Next ex-dividend date (per-symbol endpoint; bounded concurrency)
# ----------------------------------------------------------------------------- #
def _div_requests(symbols: List[str], class_as_dash: bool = False) -> Tuple[Dict[str, List[str]], List[str]]:
    """v1.6.0: (request code -> EVERY symbol that the request is made for, the
    Saudi names). QQA.NS and QQA.NSE - and QQA and QQA.US - are one request;
    the map of one original for a code left the second without its dividend,
    and the Yahoo fallback was then asked about that one alone: which of the
    two it was, and so whose EARNINGS date the fallback moved, was the order
    of the list (ChatGPT's review of 5b57d31b, the ex-dividend follow-up).
    class_as_dash: a US share class is asked as the provider writes it
    (QQA-B.US), by whichever sign the page has. PURE."""
    shares: Dict[str, List[str]] = {}
    _codes, ksa = _split_symbols(symbols)
    for raw in symbols or []:
        sym = str(raw or "").strip().upper()
        if not sym:
            continue
        for code in _split_symbols([sym])[0]:
            if class_as_dash:                                                # P1-2 of d5b16476: the venue first, by the one rule - QQA.IS is a listing in Istanbul, QQA.IS.US a US class share
                code = request_code(sym) or code
                head, dot, venue = code.rpartition(".")
                code = head.replace(".", "-") + ".US" if dot and venue == "US" else code
            if sym not in shares.setdefault(code, []):
                shares[code].append(sym)
    return shares, ksa


async def fetch_next_exdiv_map(symbols: List[str],
                               days_ahead: Optional[int] = None) -> Dict[str, str]:
    """{ORIGINAL_SYMBOL: 'YYYY-MM-DD' next ex-dividend date}. Only DECLARED
    dividends can appear — an empty entry means none announced in the window,
    which is the honest answer, not a failure."""
    if not is_enabled():
        return {}
    try:
        code_map, ksa = _div_requests(symbols)      # v1.6.0: every symbol of a request
        if ksa:
            logger.debug("[calendar_provider v%s] KSA symbols skipped "
                         "(EODHD has no Saudi coverage): %s",
                         __version__, ",".join(sorted(ksa)))
        if not code_map:
            return {}
        today = _today()
        horizon = _iso(today + _dt.timedelta(
            days=days_ahead or _env_int("TFB_CALENDAR_DIV_DAYS_AHEAD", 90, hi=365)))
        sem = asyncio.Semaphore(_env_int("TFB_CALENDAR_CONCURRENCY", 4, lo=1, hi=16))
        out: Dict[str, str] = {}

        async def _one(client: httpx.AsyncClient, code: str, origs: List[str]) -> None:
            async with sem:
                try:
                    payload = await _get_json(client, f"/div/{code}", {
                        "from": _iso(today), "to": horizon,
                    })
                except Exception as e:
                    logger.debug("[calendar_provider] div %s: %s", code,
                                 safe_error_text(e, secret_values=(_api_key(),)))
                    return
                best: Optional[_dt.date] = None
                for it in payload if isinstance(payload, list) else []:
                    if not isinstance(it, dict):
                        continue
                    d = _parse_date(it.get("date"))   # EODHD 'date' = ex-date
                    if d is not None and d >= today and (best is None or d < best):
                        best = d
                if best is not None:
                    out.update({s: _iso(best) for s in origs})

        async with _client() as client:
            await asyncio.gather(*[_one(client, c, o) for c, o in code_map.items()])
        return out
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_next_exdiv_map failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        return {}


# ----------------------------------------------------------------------------- #
# v1.4.0 - the next declared dividend's detail (amount, currency, pay date)
# ----------------------------------------------------------------------------- #
def _div_amount(item: Dict[str, Any]) -> Optional[float]:
    """The declared amount per share: 'value', else 'unadjustedValue'.
    Negative or non-numeric -> None."""
    for key in ("value", "unadjustedValue"):
        v = _num(item.get(key))
        if v is not None:
            return v if v >= 0 else None
    return None


def _div_details_of(payload: Any, today: _dt.date) -> List[Dict[str, Any]]:
    """PURE (v1.6.0): EVERY ex-date ahead that one /div/ payload names, the
    earliest first, each with its detail. (ChatGPT's review of 10c21c5a: 0.05
    on the 11th stood before 8.00 on the 12th, and the second was not known.)"""
    items = [it for it in (payload if isinstance(payload, list) else [])
             if isinstance(it, dict)]
    dated = [(d, it) for it, d in ((it, _parse_date(it.get("date"))) for it in items)
             if d is not None and d >= today]
    return [_div_detail_on([it for d, it in dated if d == best], best) for best in sorted({d for d, _it in dated})]


def _div_detail_of(payload: Any, today: _dt.date) -> Optional[Dict[str, Any]]:
    """PURE (v1.4.0). The EARLIEST future ex-date's detail from one /div/
    payload, or None when no item has a usable ex-date >= today."""
    return next(iter(_div_details_of(payload, today)), None)


def _div_detail_on(same: List[Dict[str, Any]], best: _dt.date) -> Dict[str, Any]:
    """PURE: the detail of one ex-date from every entry that names it."""
    labels = [str(it.get("currency") or "").strip().upper() for it in same]
    currencies = sorted({c for c in labels if c})
    amounts = [_div_amount(it) for it in same]
    if len(currencies) > 1 or (currencies and "" in labels):
        # Review fix (Codex P2 on PR #905): two currencies, or a declaration
        # without one next to a declaration with one, cannot be summed into a
        # currency-qualified total -> no amount, currency MIXED.
        amount, currency = None, "MIXED"
    else:
        amount = None if any(a is None for a in amounts) else round(sum(amounts), 6)
        currency = currencies[0] if currencies else None
    parts: Dict[str, float] = {}
    for c, a in zip(labels, amounts):
        if a is not None:
            parts[c] = parts.get(c, 0.0) + a

    def _first_date(key: str) -> Optional[str]:
        for it in same:
            d = _parse_date(it.get(key))
            if d is not None:
                return _iso(d)
        return None
    periods = sorted({str(it.get("period") or "").strip() for it in same
                      if str(it.get("period") or "").strip()})
    return {"ex_date": _iso(best), "amount": amount, "currency": currency,
            "pay_date": _first_date("paymentDate"), "record_date": _first_date("recordDate"),
            "declaration_date": _first_date("declarationDate"),
            "period": "/".join(periods) or None, "items": len(same),
            **({"parts": sorted((c, round(a, 6)) for c, a in parts.items())} if amount is None and parts else {})}      # v1.6.0: what IS said of a day whose amount is not known


async def fetch_next_exdiv_detail(symbols: List[str],
                                  days_ahead: Optional[int] = None
                                  ) -> Dict[str, Dict[str, Any]]:
    """v1.4.0: {ORIGINAL_SYMBOL: detail} for the next DECLARED dividend in the
    window (see _div_detail_of). Same requests as fetch_next_exdiv_map; a
    symbol with no declared dividend, or whose request failed, is absent."""
    if not is_enabled():
        return {}
    try:
        code_map, ksa = _div_requests(symbols)      # v1.6.0: every symbol of a request
        if ksa:
            logger.debug("[calendar_provider v%s] KSA symbols skipped "
                         "(EODHD has no Saudi coverage): %s",
                         __version__, ",".join(sorted(ksa)))
        if not code_map:
            return {}
        today = _today()
        horizon = _iso(today + _dt.timedelta(
            days=days_ahead or _env_int("TFB_CALENDAR_DIV_DAYS_AHEAD", 90, hi=365)))
        sem = asyncio.Semaphore(_env_int("TFB_CALENDAR_CONCURRENCY", 4, lo=1, hi=16))
        out: Dict[str, Dict[str, Any]] = {}

        async def _one(client: httpx.AsyncClient, code: str, origs: List[str]) -> None:
            async with sem:
                try:
                    payload = await _get_json(client, f"/div/{code}", {
                        "from": _iso(today), "to": horizon,
                    })
                except Exception as e:
                    logger.debug("[calendar_provider] div detail %s: %s", code,
                                 safe_error_text(e, secret_values=(_api_key(),)))
                    return
                detail = _div_detail_of(payload, today)
                if detail is not None:
                    out.update({s: dict(detail) for s in origs})

        async with _client() as client:
            await asyncio.gather(*[_one(client, c, o) for c, o in code_map.items()])
        return out
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_next_exdiv_detail failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        return {}


# ----------------------------------------------------------------------------- #
# v1.6.0 - the dividend request and how it went
# ----------------------------------------------------------------------------- #
_DIV_TRIES = 3                                  # one name, one request: a lost answer is asked for again before it is a failure
_DIV_WAIT_S = 1.0                               # ... after 1 s, then 3 s


def _div_foreign(item: Dict[str, Any], code: str) -> bool:
    """PURE (v1.6.0): an entry of the answer for `code` that names ANOTHER
    security (ChatGPT's review of 10c21c5a: a dividend of December under the
    code QQA was taken as QQB's own answer, and QQB was bought). A field that
    is there is read by its name in any case of its letters, and what it says
    by the one rule for the spellings of a security (names_asked): read by its
    letters, London's own QQA.L was another security than the QQA.LSE that was
    asked, and Istanbul's QQA.IS the US class share's own (P1-2 and P1-3 of
    its review of 4872a6e5)."""
    return any(str(key).strip().lower() in ("code", "symbol", "ticker") and str(v or "").strip() and not _names_asked(v, code) for key, v in item.items())


def _div_error(item: Dict[str, Any]) -> bool:
    """PURE (v1.6.0): an entry that carries the provider's error ("Rate limit
    exceeded" beside a dividend was taken as an answer)."""
    return any(str(key).strip().lower() in ("error", "errors", "message") and v not in (None, "", False, 0, [], {}) for key, v in item.items())


def _div_read(payload: Any, today: _dt.date, code: str = "") -> Tuple[List[Dict[str, Any]], str, str]:
    """PURE (v1.6.0): (every dividend ahead, the earliest first, "answered" |
    "malformed", why). An answer is read WHOLE: a list, of entries that each
    hold one whole day as their ex-date, are the asked security's own and
    carry no error. An empty list is an answer - no dividend is declared in
    the window. Of a malformed one the dividends that could still be read are
    given (they must block when they are near); the answer clears nothing.
    After its review of 577ef970 (P1-4: "Separate issuer
    identification from answer validity"): whose an entry is and whether it
    can be relied on are two questions. A day that stands beside an error is
    known, without an amount - a dividend of the 12th went with its error, and
    the next empty answer cleared the name; one of another security gives no
    day. One entry that was sent without its list is read as such an entry."""
    alone = isinstance(payload, dict)
    if not alone and not isinstance(payload, list):
        return [], "malformed", "not a list of dividends"
    items = [payload] if alone else payload
    mine = [it for it in items if isinstance(it, dict) and not (code and _div_foreign(it, code))]
    whole = [it for it in mine if _whole_date(it.get("date"))[0] is not None]
    said = [it for it in mine if code and _div_error(it)]
    foreign = sum(1 for it in items if isinstance(it, dict)) - len(mine)
    odd = len(items) - foreign - len(whole) - sum(1 for it in said if it not in whole)
    why = "; ".join(w for w in ("not a list of dividends" if alone else "",
                                "%d of %d entries hold no whole ex-date" % (odd, len(items)) if odd and not alone else "",
                                "%d of %d entries names another security" % (foreign, len(items)) if foreign and not alone else "",
                                "%d of %d entries carries an error of the provider" % (len(said), len(items)) if said and not alone else "") if w)
    unsure = {_iso(_whole_date(it.get("date"))[0]) for it in (whole if alone else said) if _whole_date(it.get("date"))[0] is not None}
    return ([dict(d, amount=None, currency=None) if d["ex_date"] in unsure else d for d in _div_details_of(whole, today)],
            "malformed" if why else "answered", why)


async def fetch_next_exdiv_report(symbols: List[str],
                                  days_ahead: Optional[int] = None,
                                  today: Optional[_dt.date] = None
                                  ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[str, str]]]:
    """v1.6.0: (details, asked). details: {ORIGINAL_SYMBOL: the next DECLARED
    dividend in the window (_div_detail_of), with "every": all of them, the
    earliest first}. asked: {ORIGINAL_SYMBOL:
    {"outcome": "answered" | "failed" | "malformed" | "rejected" | "not
    covered" | "not asked", "why": words}} for every symbol given - an empty
    entry of the two older readers could be a name without a dividend or a
    request that failed, and a plan bought before a special dividend that no
    answer had named. One request a security (every spelling of it shares the
    answer), on the caller's own day when it hands one in. Never raises."""
    syms = [str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()]
    asked: Dict[str, Dict[str, str]] = {}

    def rest(outcome: str, why: str) -> None:
        for s in syms:
            asked.setdefault(s, {"outcome": outcome, "why": why})

    if not is_enabled():
        rest("not asked", "the provider is switched off or has no key")
        return {}, asked
    out: Dict[str, Dict[str, Any]] = {}
    try:
        shares, ksa = _div_requests(syms, class_as_dash=True)
        for s in ksa:
            asked[s] = {"outcome": "not covered", "why": "the provider does not cover the Saudi market"}
        day = today or _today()
        horizon = _iso(day + _dt.timedelta(
            days=days_ahead or _env_int("TFB_CALENDAR_DIV_DAYS_AHEAD", 90, hi=365)))
        sem = asyncio.Semaphore(_env_int("TFB_CALENDAR_CONCURRENCY", 4, lo=1, hi=16))

        async def _one(client: httpx.AsyncClient, code: str, origs: List[str]) -> None:
            async with sem:
                for turn in range(_DIV_TRIES):
                    try:
                        payload = await _get_json(client, f"/div/{code}", {"from": _iso(day), "to": horizon})
                        break
                    except Exception as e:
                        status = getattr(getattr(e, "response", None), "status_code", None)
                        lost = status == 429 or (isinstance(status, int) and status >= 500) or isinstance(e, httpx.TransportError)
                        if lost and turn + 1 < _DIV_TRIES:
                            await asyncio.sleep(_DIV_WAIT_S * (1 + 2 * turn))
                            continue
                        logger.debug("[calendar_provider] div report %s: %s", code,
                                     safe_error_text(e, secret_values=(_api_key(),)))
                        why = _why_failed(e)
                        said = {"outcome": "rejected", "why": "the provider does not know its code"} if status == 404 else \
                            {"outcome": "failed", "why": "not a list of dividends" if why == "not an earnings list" else why}
                        asked.update({s: dict(said) for s in origs})
                        return
                every, outcome, why = _div_read(payload, day, code)
                asked.update({s: {"outcome": outcome, "why": why} for s in origs})
                if every:
                    out.update({s: dict(every[0], every=[dict(d) for d in every]) for s in origs})

        if shares:
            async with _client() as client:
                await asyncio.gather(*[_one(client, c, o) for c, o in shares.items()])
        rest("not covered", "it has no code at the provider")
        return out, asked
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_next_exdiv_report failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        rest("failed", _why_failed(e))
        return out, asked


# ----------------------------------------------------------------------------- #
# IPO calendar (market-wide window; feeds pillar (c) rotation-candidate work)
# ----------------------------------------------------------------------------- #
async def fetch_ipos(days_ahead: int = 30) -> List[Dict[str, Any]]:
    """Upcoming IPOs in the window, normalized best-effort. List of dicts:
    {code, name, exchange, start_date, currency, price_from, price_to}."""
    if not is_enabled():
        return []
    try:
        today = _today()
        async with _client() as client:
            payload = await _get_json(client, "/calendar/ipos", {
                "from": _iso(today),
                "to": _iso(today + _dt.timedelta(days=max(1, min(days_ahead, 180)))),
            })
        items = payload.get("ipos") if isinstance(payload, dict) else payload
        out: List[Dict[str, Any]] = []
        for it in items or []:
            if not isinstance(it, dict):
                continue
            out.append({
                "code": str(it.get("code") or it.get("symbol") or "").strip().upper(),
                "name": str(it.get("name") or "").strip(),
                "exchange": str(it.get("exchange") or "").strip(),
                "start_date": str(it.get("start_date") or it.get("date") or "").strip()[:10],
                "currency": str(it.get("currency") or "").strip(),
                "price_from": it.get("price_from"),
                "price_to": it.get("price_to"),
            })
        out.sort(key=lambda x: x.get("start_date") or "9999-99-99")
        return out
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_ipos failed: %s", __version__,
                     safe_error_text(e, secret_values=(_api_key(),)))
        return []


# ----------------------------------------------------------------------------- #
# v1.1.0 (Fix F2) — Yahoo earnings/ex-div fallback for EODHD blanks
# ----------------------------------------------------------------------------- #
def _yahoo_fallback_enabled() -> bool:
    """v1.1.0 (Fix F2): fill EODHD-blank earnings/ex-div dates from Yahoo.
    Default ON; TFB_CAL_YAHOO_FALLBACK=0/false/off/no restores v1.0.1
    byte-identically."""
    return (os.getenv("TFB_CAL_YAHOO_FALLBACK") or "1").strip().lower() in (
        "1", "true", "yes", "on")


def _yahoo_symbol_for_cal(symbol: str) -> str:
    """Yahoo form of a TFB symbol for calendar lookups: `.US` strips to the
    bare ticker; `.SR` and other real exchange suffixes pass through
    (Yahoo uses the same `.SR` form for Tadawul)."""
    s = (symbol or "").strip().upper()
    if s.endswith(".US"):
        return s[:-3]
    return s


def _fallback_is_its_own(symbol: str) -> bool:
    """P1-5 of ChatGPT's review of d8e850a2 ("an ambiguous mapping must
    establish no clearance"): the fallback is asked about a symbol only under
    a ticker that is ITS OWN - one that, read as a page's spelling, this
    calendar asks about by the very same request code. QQA.L.US, a US class
    share, strips to QQA.L: to Yahoo, and to this calendar, the London
    listing; QQA.C.US strips to QQA.C, QQA.TO.US to the Toronto one. Under
    such a ticker the fallback's word is another listing's, or nobody's, and
    it is not asked. So two spellings that share a fallback ticker are one
    request, and one security: what is known of a report under one of them
    is not forgotten under the other. A symbol that has no request code is
    asked as before. PURE."""
    try:
        mine = request_code(symbol)
        return (not mine) or request_code(_yahoo_symbol_for_cal(symbol)) == mine
    except Exception:  # noqa: BLE001 - a mapping that cannot be told is not its own
        return False


class _YahooNotADate(ValueError):
    """v1.5.0 (P1-6 of ChatGPT's review of da2b4d5e): a Yahoo reading held a
    value that is no date. It carries what could be read beside it (earn,
    exdiv): a report that is near must still block - but a reading with
    such a value in it is no answer, and clears nothing."""

    def __init__(self, earn: Optional[_dt.date] = None, exdiv: Optional[_dt.date] = None, days: Any = ()):
        super().__init__("a value of the Yahoo reading is not a date")
        self.earn, self.exdiv, self.days = earn, exdiv, tuple(days)


class _Reading(tuple):
    """(next_earnings, next_exdiv) as _yf_calendar_dates always gave it - with
    .days: EVERY earnings day of the reading that is not past, earliest first
    (P1-1 of 91494745: the first may have passed when the calendar is read)."""

    def __new__(cls, earn: Optional[_dt.date], exdiv: Optional[_dt.date], days: Any = ()) -> "_Reading":
        self = super().__new__(cls, (earn, exdiv))
        self.days = tuple(days)
        return self


class _Day(_dt.date):
    """The earliest future earnings day as _yf_earnings_dates_future always
    gave it - with .days: every future day of the reading, earliest first."""

    def __new__(cls, day: _dt.date, days: Any = ()) -> "_Day":
        self = super().__new__(cls, day.year, day.month, day.day)
        self.days = tuple(days)
        return self


def _days_of(value: Any) -> List[_dt.date]:
    """Every day that a Yahoo reading gave: its .days, or - of a plain date,
    as an older reader or a test gives one - that one day."""
    days = getattr(value, "days", None)
    return list(days) if days is not None else ([value] if isinstance(value, _dt.date) else [])


def _whole_date(v: Any) -> Tuple[Optional[_dt.date], bool]:
    """(the day, True) when the WHOLE value is one day - a date, a time, or a
    text that is exactly YYYY-MM-DD or one ISO time; (None, True) for a
    value that is not there (None, an empty text, a time that is not one:
    pandas' NaT); (None, False) for anything else: "2026-12-24x" is no
    date, and its first ten letters are not read as one. PURE."""
    if v is None:
        return None, True
    if isinstance(v, _dt.datetime):
        try:
            return (v.date(), True) if v == v else (None, True)     # NaT is not equal to itself
        except Exception:
            return None, True
    if isinstance(v, _dt.date):
        return v, True
    if not isinstance(v, str):
        try:                                   # a time of another library's own kind says its day itself
            d = v.date() if callable(getattr(v, "date", None)) else None
        except Exception:
            d = None
        if isinstance(d, _dt.date):
            return d, True
        if type(v).__name__ != "datetime64":   # numpy's time has no day of its own to give: its text is one ISO time
            return None, False
        v = str(v)
    t = v.strip()
    if not t:
        return None, True
    try:
        if len(t) == 10:
            return (_dt.date.fromisoformat(t), True) if (t[4] == "-" == t[7] and (t[:4] + t[5:7] + t[8:]).isdigit()) else (None, False)
        return (_dt.datetime.fromisoformat(t).date(), True) if (len(t) >= 16 and t[4] == "-" == t[7] and t[10] in " T") else (None, False)
    except ValueError:
        return None, False


def _yf_calendar_dates(ysym: str, today: Optional[_dt.date] = None) -> Tuple[Optional[_dt.date], Optional[_dt.date]]:
    """SYNC worker (runs in a thread): (next_earnings, next_exdiv) from
    yfinance Ticker(...).calendar. Tolerates the dict shape (yfinance
    >=0.2.28: {'Earnings Date': [date, ...], 'Ex-Dividend Date': date})
    and degrades to (None, None) on anything else.
    v1.5.0, after ChatGPT's review of da2b4d5e. P1-5: of several earnings
    days the EARLIEST THAT IS NOT PAST is the next report - a day that has
    passed is left out before the earliest is chosen (7 and 12 Nov read on
    10 Nov: the 12th), and only when none is ahead is the earliest of all
    given, as it was. P1-6: every value is read whole (_whole_date); when
    one of them is no date the reading raises _YahooNotADate with what
    could be read beside it."""
    try:
        cal = _yf.Ticker(ysym).calendar  # type: ignore[union-attr]
    except Exception as e:
        # v1.2.0 (F2b): rate-limit-class exceptions RE-RAISE so the caller
        # can count them — a blocked endpoint must never report as empty.
        if "ratelimit" in type(e).__name__.lower():
            raise
        return None, None
    if not isinstance(cal, dict) or not cal:
        return None, None

    today, bad = today or _today(), False
    days: List[_dt.date] = []
    raw_e = cal.get("Earnings Date")
    for item in (raw_e if isinstance(raw_e, (list, tuple)) else [raw_e]):
        d, ok = _whole_date(item)
        bad = bad or not ok
        if d is not None:
            days.append(d)
    ahead = sorted({d for d in days if d >= today})
    earn: Optional[_dt.date] = ahead[0] if ahead else min(days) if days else None
    exdiv, ok = _whole_date(cal.get("Ex-Dividend Date"))
    if bad or not ok:
        raise _YahooNotADate(earn, exdiv, ahead)
    return _Reading(earn, exdiv, ahead)


def _yf_earnings_dates_future(ysym: str, today: Optional[_dt.date] = None) -> Optional[_dt.date]:
    """v1.2.0 (F2b) SYNC worker: earliest FUTURE date from yfinance's
    get_earnings_dates — the endpoint that KEEPS WORKING from datacenter
    IPs where Ticker.calendar rate-limits (Render shell proof 2026-07-14:
    calendar=YFRateLimitError while this returned NMM 2026-08-20 and
    2222.SR 2026-08-04 in the same second). Raises on rate-limit so the
    caller can classify; returns None on genuinely absent data."""
    df = _yf.Ticker(ysym).get_earnings_dates(limit=12)  # type: ignore[union-attr]
    idx = getattr(df, "index", None)
    if idx is None:
        return None
    today = today or _today()
    ahead: set = set()
    bad = False
    for x in idx:
        d, ok = _whole_date(x)                 # v1.5.0 (P1-6 of da2b4d5e): the whole value, not its first ten letters
        bad = bad or not ok
        if d is not None and d >= today:
            ahead.add(d)
    days = sorted(ahead)
    best: Optional[_dt.date] = _Day(days[0], days) if days else None
    if bad:
        raise _YahooNotADate(best, None, days)
    return best


async def _yahoo_calendar_one(sem: asyncio.Semaphore, orig: str,
                              today: _dt.date,
                              out_earn: Dict[str, str],
                              out_exdiv: Dict[str, str],
                              throttled: List[int],
                              not_dates: Optional[set] = None,
                              out_days: Optional[Dict[str, List[str]]] = None) -> None:
    """One symbol through the thread-pooled yfinance call, bounded by the
    shared semaphore and the module timeout. Only FUTURE dates land.
    not_dates (v1.5.0, P1-6 of da2b4d5e): takes the symbol when one of its
    readings held a value that is no date - what could be read beside it
    still lands (a near report blocks), and the caller says that the
    reading is no answer.
    out_days (P1-1 of 91494745): takes every future earnings day that either
    reading gave for the symbol, earliest first. The date that lands is the
    earliest of them all - of two readings that disagree, the earlier day."""
    async with sem:
        ysym = _yahoo_symbol_for_cal(orig)
        tmo = float(_env_int("TFB_CALENDAR_TIMEOUT_SEC", 12, lo=2, hi=120))
        earn: Optional[_dt.date] = None
        exdiv: Optional[_dt.date] = None
        seen: set = set()                      # every day that either reading gave
        # Tier 1 (v1.2.0 F2b): get_earnings_dates — survives datacenter
        # throttling that kills Ticker.calendar. Earnings only.
        try:
            earn = await asyncio.wait_for(
                asyncio.to_thread(_yf_earnings_dates_future, ysym, today),
                timeout=tmo)
            seen.update(_days_of(earn))
        except _YahooNotADate as bad:
            earn = bad.earn
            seen.update(bad.days or _days_of(earn))
            if not_dates is not None:
                not_dates.add(orig)
        except Exception as e:
            if "ratelimit" in type(e).__name__.lower():
                throttled[0] += 1
            logger.debug("[calendar_provider] yahoo earnings_dates %s: %s",
                         orig, safe_error_text(e))
        # Tier 2: Ticker.calendar — ex-div (its only source) + earnings
        # backup. Throttles here are classified too, never silently eaten.
        try:
            try:
                got = await asyncio.wait_for(
                    asyncio.to_thread(_yf_calendar_dates, ysym, today), timeout=tmo)
                c_earn, exdiv = got
                seen.update(_days_of(got) if getattr(got, "days", None) is not None else _days_of(c_earn))
            except _YahooNotADate as bad:
                c_earn, exdiv = bad.earn, bad.exdiv
                seen.update(bad.days or _days_of(c_earn))
                if not_dates is not None:
                    not_dates.add(orig)
            # v1.5.0 (P1-6 of a66133c9): when the two readings name different days ahead, the EARLIER one stands - a report that may
            # be near must still block; the later one is never taken in its place
            if c_earn is not None and c_earn >= today and (earn is None or earn < today or c_earn < earn):
                earn = c_earn
            elif earn is None:
                earn = c_earn
        except Exception as e:
            if "ratelimit" in type(e).__name__.lower():
                throttled[0] += 1
            logger.debug("[calendar_provider] yahoo calendar %s: %s", orig,
                         safe_error_text(e))
        ahead = sorted(d for d in seen if isinstance(d, _dt.date) and d >= today)
        if ahead:
            earn = ahead[0]                    # the earliest of every day that was read (P1-1 of 91494745)
        if earn is not None and earn >= today:
            out_earn[orig] = _iso(earn)
            if out_days is not None:
                out_days[orig] = [_iso(d) for d in (ahead or [earn])]
        if exdiv is not None and exdiv >= today:
            out_exdiv[orig] = _iso(exdiv)


async def _yahoo_calendar_fill(base: Dict[str, Dict[str, Optional[str]]],
                               today: _dt.date,
                               report: Optional[Dict[str, Any]] = None) -> Tuple[int, int]:
    """Fill-only pass over `base` for symbols missing either event date.
    Earnings and ex-dividend fill independently. EODHD values are never
    overwritten. Returns (earnings_filled, exdiv_filled). Never raises.
    report (v1.5.0, after ChatGPT's review of da2b4d5e): a caller that says
    how each request went hands a dict in, and gets {"earlier": {symbol: the
    primary's date that an EARLIER Yahoo date took the place of}, "not_dates":
    the symbols whose Yahoo reading held a value that is no date}. For such a
    caller an adverse date is never dropped (P1-5): Yahoo was asked about a
    name because its ex-dividend date was missing, and names an earlier
    report than the primary did - the earlier one stands.
    After the review of 91494745 (P1-1): report["primary"], when the caller
    hands it in, is {symbol: every upcoming day the primary gave}; the fill
    then leaves in report["days"] {symbol: every upcoming day that EITHER
    supplier gave, earliest first} - the date of the name is the first, and
    the ones after it are kept beside it."""
    try:
        if not _yahoo_fallback_enabled():
            return 0, 0
        if _yf is None:
            logger.info("[calendar_provider v%s] yahoo fallback unavailable "
                        "(yfinance not importable) — EODHD blanks stay blank",
                        __version__)
            return 0, 0
        missing = [s for s, d in base.items()
                   if (d.get("next_earnings_date") is None
                       or d.get("next_ex_div_date") is None)]
        strange = [s for s in missing if not _fallback_is_its_own(s)]
        if strange:                            # P1-5 of d8e850a2: a ticker that is another listing's establishes nothing
            missing = [s for s in missing if s not in strange]
            logger.info("[calendar_provider v%s] yahoo fallback not asked about %d symbol(s) "
                        "whose ticker there is another listing's", __version__, len(strange))
        if not missing:
            return 0, 0
        sem = asyncio.Semaphore(_env_int("TFB_CALENDAR_CONCURRENCY", 4,
                                         lo=1, hi=16))
        f_earn: Dict[str, str] = {}
        f_exdiv: Dict[str, str] = {}
        _throttled = [0]
        not_dates: set = set()
        f_days: Dict[str, List[str]] = {}
        await asyncio.gather(*[
            _yahoo_calendar_one(sem, s, today, f_earn, f_exdiv, _throttled, not_dates, f_days)
            for s in missing
        ])
        n_e = n_d = 0
        earlier: Dict[str, str] = {}
        for s, d in f_earn.items():
            if base.get(s, {}).get("next_earnings_date") is None:
                base[s]["next_earnings_date"] = d
                n_e += 1
            elif report is not None and d < str(base[s]["next_earnings_date"]):      # P1-5 of da2b4d5e: both are YYYY-MM-DD - the earlier day
                earlier[s] = str(base[s]["next_earnings_date"])
                base[s]["next_earnings_date"] = d
        if report is not None:
            primary = report.get("primary") if isinstance(report.get("primary"), dict) else {}
            days = {s: sorted(set(primary.get(s) or []) | set(f_days.get(s) or []) | ({str(d["next_earnings_date"])} if d.get("next_earnings_date") else set()))
                    for s, d in base.items()}
            report.update(earlier=earlier, not_dates=set(not_dates), days={s: v for s, v in days.items() if v})
        if report is not None:                     # v1.6.0: every ex-date that the fallback names, whatever the primary named
            report["exdiv"] = dict(f_exdiv)
        for s, d in f_exdiv.items():
            if base.get(s, {}).get("next_ex_div_date") is None:
                base[s]["next_ex_div_date"] = d
                n_d += 1
        if n_e or n_d or _throttled[0]:
            logger.info("[calendar_provider v%s F2] yahoo fallback filled "
                        "earnings=%d exdiv=%d of %d blank (throttled=%d): %s",
                        __version__, n_e, n_d, len(missing), _throttled[0],
                        ",".join(sorted(f_earn)[:20]))
        return n_e, n_d
    except Exception as e:
        logger.error("[calendar_provider v%s] yahoo fallback pass failed: %s",
                     __version__, safe_error_text(e))
        return 0, 0


# ----------------------------------------------------------------------------- #
# The one call consumers need: merged per-symbol event context
# ----------------------------------------------------------------------------- #
async def fetch_event_context(symbols: List[str]) -> Dict[str, Dict[str, Optional[str]]]:
    """{SYMBOL: {"next_earnings_date": str|None, "next_ex_div_date": str|None}}
    for EVERY input symbol (uniform shape — KSA symbols carry None/None).
    These keys are exactly what track_performance v6.14.0 reads to compute
    the Signal_History "Days To Earnings" / "Days To ExDiv" columns."""
    syms = [str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()]
    base: Dict[str, Dict[str, Optional[str]]] = {
        s: {"next_earnings_date": None, "next_ex_div_date": None} for s in syms
    }
    if not syms or not _flag_enabled():
        return base
    if not is_enabled():  # v1.1.0: EODHD unconfigured — Yahoo-only degrade
        logger.info("[calendar_provider v%s] EODHD key missing — "
                    "Yahoo-only degraded mode", __version__)
    try:
        ksa = sorted(s for s in syms if _is_ksa(s))
        if ksa:  # v1.0.1: one notice per context call (sub-fns log at DEBUG)
            logger.info("[calendar_provider v%s] EODHD has no Saudi coverage "
                        "for: %s — trying the v1.1.0 Yahoo fallback",
                        __version__, ",".join(ksa))
        earn, exdiv = await asyncio.gather(
            fetch_earnings_map(syms), fetch_next_exdiv_map(syms)
        )
        for s, d in earn.items():
            if s in base:
                base[s]["next_earnings_date"] = d
        for s, d in exdiv.items():
            if s in base:
                base[s]["next_ex_div_date"] = d
        # v1.1.0 (Fix F2): Yahoo fills what EODHD left blank (fill-only).
        await _yahoo_calendar_fill(base, _today())
        return base
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_event_context failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        return base


async def fetch_event_context_report(symbols: List[str], today: Optional[_dt.date] = None
                                     ) -> Tuple[Dict[str, Dict[str, Optional[str]]], Dict[str, Any]]:
    """v1.5.0: (fetch_event_context's own answer, {"earnings": {SYMBOL:
    {"outcome", "why"}}}) - the same requests, with how each symbol's earnings
    request went (fetch_earnings_report). A name whose date the Yahoo fallback
    gave is answered by it; one no request answered and the fallback did not
    fill stays as its request left it. today: the caller's own day - every
    reading of the report is counted from it (ONE CLOCK); the provider's own
    day (UTC) when it is not given."""
    syms = [str(s or "").strip().upper() for s in (symbols or []) if str(s or "").strip()]
    base: Dict[str, Dict[str, Optional[str]]] = {
        s: {"next_earnings_date": None, "next_ex_div_date": None} for s in syms
    }
    asked: Dict[str, Dict[str, str]] = {
        s: {"outcome": "not asked", "why": "the calendar is switched off"} for s in syms}
    divs: Dict[str, Dict[str, str]] = {s: dict(asked[s]) for s in syms}      # v1.6.0: the same, of its dividend request - "dividends"; and the dividend itself, with its amount - "paid"
    details: Dict[str, Dict[str, Any]] = {}
    others: Dict[str, List[str]] = {}                                          # v1.6.0: the ex-dates that only the fallback names
    if not syms or not _flag_enabled():
        return base, {"earnings": asked, "dividends": divs, "paid": details, "others": others}
    if not is_enabled():
        logger.info("[calendar_provider v%s] EODHD key missing — "
                    "Yahoo-only degraded mode", __version__)
    try:
        ksa = sorted(s for s in syms if _is_ksa(s))
        if ksa:
            logger.info("[calendar_provider v%s] EODHD has no Saudi coverage "
                        "for: %s — trying the v1.1.0 Yahoo fallback",
                        __version__, ",".join(ksa))
        # ONE CLOCK (found with the model after the review of ab5c4d2e): the provider's own day is UTC, its caller's - the calendar's
        # sync, and the plan after it - is Riyadh. Between midnight and 03:00 Riyadh the two differ, and "the fallback names an
        # earlier report", "the primary names none", "this is the name's first date" were each decided on a day that the caller
        # did not share: a date that had passed for the caller still stood first here, and the word that was given for it went to
        # the date after it - another supplier's, or a failed answer's. A caller that hands its day in has every reading of this
        # report - the request's window, both suppliers' days, who answered - counted from that one day.
        day = today or _today()
        (earn, said), (paid, said_div) = await asyncio.gather(
            fetch_earnings_report(syms, today=day), fetch_next_exdiv_report(syms, today=day)
        )
        exdiv = {s: d["ex_date"] for s, d in paid.items() if d.get("ex_date")}
        divs.update({s: dict(said_div[s]) for s in syms if s in said_div})
        details.update(paid)
        for s in syms:
            if s in said:
                asked[s] = dict(said[s])
        for s, d in earn.items():
            if s in base:
                base[s]["next_earnings_date"] = d
        for s, d in exdiv.items():
            if s in base:
                base[s]["next_ex_div_date"] = d
        blank = {s for s in syms if base[s]["next_earnings_date"] is None}
        primary_days = {s: [base[s]["next_earnings_date"], *(asked.get(s, {}).get("then") or [])] for s in syms if base[s]["next_earnings_date"]}
        filled: Dict[str, Any] = {"primary": primary_days}
        await _yahoo_calendar_fill(base, day, filled)
        others.update({s: [d] for s, d in (filled.get("exdiv") or {}).items() if d not in {x.get("ex_date") for x in (details.get(s) or {}).get("every") or []}})
        earlier, not_dates = filled.get("earlier") or {}, filled.get("not_dates") or set()
        for s in syms:
            first = {k: v for k, v in (asked.get(s) or {}).items() if k != "then"}      # v1.5.0 (P1-6 of a66133c9): whose date it is, and how the primary request went
            how = "the primary request %s%s" % (first.get("outcome") or "not said", (": " + str(first["why"])) if first.get("why") else "")
            if s in not_dates:
                # P1-6 of da2b4d5e: the Yahoo reading held a value that is no date. What could be read of it stays on the row - a
                # report that is near still blocks - and the reading is no answer: it clears nothing. That holds too where the
                # primary request had answered: what the value stood for - an earlier report, perhaps - is not known.
                # P1-4 of 91494745: and it is "malformed", not "failed" - a report that could not be read is no outage, and a
                # distant date that was known yesterday does not clear the name either.
                asked[s] = {"outcome": "malformed", "supplier": "yahoo", "primary": first,
                            "why": "the Yahoo fallback's answer holds a value that is not a date, %s" % how}
            elif str(first.get("outcome") or "") == "malformed" and ((s in blank and base[s]["next_earnings_date"] is not None) or s in earlier):
                # P1-4 of ab5c4d2e: the primary's reading of this name's report was no report. A date of the fallback does not turn
                # that into an answer: the date stays on the row - it blocks when it is near - and the name stays malformed. No date
                # clears it until the provider's own request answers for the name (run_calendar_sync holds that from run to run).
                asked[s] = {"outcome": "malformed", "supplier": "yahoo", "primary": first,
                            "why": "%s, and a date of the Yahoo fallback does not answer it" % (str(first.get("why") or "").strip() or "the primary request's answer was no report")}
            elif s in blank and base[s]["next_earnings_date"] is not None:
                asked[s] = {"outcome": "answered", "supplier": "yahoo", "primary": first, "why": "by the Yahoo fallback, %s" % how}
            elif s in earlier:                                      # P1-5 of da2b4d5e: an adverse date that was obtained is kept, whoever gave it
                asked[s] = {"outcome": "answered", "supplier": "yahoo", "primary": first,
                            "why": "by the Yahoo fallback, which names an earlier report than the primary request's (%s)" % earlier[s]}
            # P1-1 of 91494745: the reports after the name's first, from either supplier - the first may have passed when the calendar is read
            every = (filled.get("days") or {}).get(s) or primary_days.get(s) or []
            later = [d for d in every if base[s]["next_earnings_date"] and d > base[s]["next_earnings_date"]]
            asked[s] = dict({k: v for k, v in asked[s].items() if k != "then"}, **({"then": later} if later else {}))
            # P1-1 of 49f8b279: the days that the PRIMARY's own answer named for the name, apart from the fallback's. Whether an
            # answer replaces what was known is decided on these and on the primary's own word alone - never on which supplier
            # happens to name the earliest date of the run (run_calendar_sync._replaces). A name without "own" has none.
            if primary_days.get(s):
                asked[s]["own"] = list(primary_days[s])
        return base, {"earnings": asked, "dividends": divs, "paid": details, "others": others}
    except Exception as e:
        logger.error("[calendar_provider v%s] fetch_event_context failed: %s",
                     __version__, safe_error_text(e, secret_values=(_api_key(),)))
        why = _why_failed(e)
        return base, {"earnings": {s: {"outcome": "failed", "why": why} for s in syms},
                      "dividends": {s: d if d.get("outcome") != "not asked" else {"outcome": "failed", "why": why} for s, d in divs.items()}, "paid": details, "others": others}


# ----------------------------------------------------------------------------- #
# Sync wrappers (for worker/CLI callers outside an event loop)
# ----------------------------------------------------------------------------- #
def _run_sync(coro: Any) -> Any:
    try:
        return asyncio.run(coro)
    except RuntimeError:  # already inside a loop — run on a fresh one
        loop = asyncio.new_event_loop()
        try:
            return loop.run_until_complete(coro)
        finally:
            loop.close()


def fetch_event_context_sync(symbols: List[str]) -> Dict[str, Dict[str, Optional[str]]]:
    return _run_sync(fetch_event_context(symbols))


def fetch_event_context_report_sync(symbols: List[str], today: Optional[_dt.date] = None
                                    ) -> Tuple[Dict[str, Dict[str, Optional[str]]], Dict[str, Any]]:
    return _run_sync(fetch_event_context_report(symbols, today))


def fetch_ipos_sync(days_ahead: int = 30) -> List[Dict[str, Any]]:
    return _run_sync(fetch_ipos(days_ahead))


def fetch_last_earnings_sync(symbols: List[str],
                             days_back: Optional[int] = None
                             ) -> Dict[str, Dict[str, Any]]:
    """v1.3.0: sync wrapper of fetch_last_earnings_map."""
    return _run_sync(fetch_last_earnings_map(symbols, days_back))


def fetch_next_exdiv_detail_sync(symbols: List[str],
                                 days_ahead: Optional[int] = None
                                 ) -> Dict[str, Dict[str, Any]]:
    """v1.4.0: sync wrapper of fetch_next_exdiv_detail."""
    return _run_sync(fetch_next_exdiv_detail(symbols, days_ahead))


# ----------------------------------------------------------------------------- #
# Self-test / contract check:  python3 -m core.providers.calendar_provider AAPL ...
# ----------------------------------------------------------------------------- #
if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # v1.0.1: httpx logs full request URLs at INFO — including api_token.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = [a for a in sys.argv[1:] if a.strip()] or ["AAPL", "MSFT.US", "2222.SR"]
    print(f"calendar_provider v{__version__} | enabled={is_enabled()} "
          f"| base={_base_url()}")
    if not is_enabled():
        print("Set TFB_CALENDAR_ENABLED=1 (and EODHD_API_KEY) to run the live "
              "contract check. Disabled path returned:", 
              json.dumps(fetch_event_context_sync(args)))
        sys.exit(0)
    ctx = fetch_event_context_sync(args)
    print(json.dumps(ctx, indent=2, sort_keys=True))
    ipos = fetch_ipos_sync(30)
    print(f"upcoming IPOs (30d): {len(ipos)}"
          + (f" | first: {ipos[0]}" if ipos else ""))
