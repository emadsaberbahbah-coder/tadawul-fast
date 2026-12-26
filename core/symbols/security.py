#!/usr/bin/env python3
# core/symbols/security.py
"""
core.symbols.security - one word for every spelling of a security (v1.0.0)

The calendar's run asks its provider once for QQA and QQA.US, and holds what
it knows by that one request; the plan looked the same dividend up by the
letters that the page happened to have. ChatGPT's review of 577ef970 (P1-3):
"Apply the producer's security identity consistently at the cut and in
#1364's later check. Preserve the distinction from QQAB.US."

So the rule stands here, once. It needs no package beside the repository: the
job that leaves the day's receipt has no HTTP client, and the provider's own
module does not load there. core/providers/calendar_provider.py 1.6.0 and
scripts/run_calendar_sync.py take it from here, the plan and the receipt too.

PURE: nothing here reads the environment, a file or the network.
"""
from __future__ import annotations

from typing import Any, Tuple

from core.symbols.normalize import _YAHOO_TO_EODHD_SUFFIX, CRYPTO_COMMON, EXCHANGE_SUFFIXES, FIAT_CODES, is_ksa, to_eodhd_symbol

__version__ = "1.0.0"
__all__ = ["us_class", "explicit_us", "venue_code", "request_code", "one_word", "security_key", "names_asked"]


def us_class(symbol: str) -> str:
    """P1-5 of ChatGPT's review of d8e850a2: a share class written with a dash
    and NO venue - QQA-C, QQA-L - is a US class share by the pages' own
    convention (a venue stands after a dot), and is asked as that spelling
    with its venue: QQA-C.US, the code of the page's QQA-C.US itself. The
    shared normalizer turns a one-letter class into a dot first and then
    reads QQA.L as a London listing and QQA.C as no US listing at all: QQA-C
    and QQA-C.US were two securities under one Yahoo ticker, and QQA-L was
    asked about in London. A class of several letters already gets .US there;
    a symbol with a dot is the page's own word for its venue and is left as
    it is."""
    head, dash, cls = symbol.partition("-")
    if dash and "." not in symbol and head.isalnum() and len(cls) == 1 and cls.isalpha():
        return symbol + ".US"
    return symbol


def explicit_us(symbol: Any) -> bool:
    """Whether a symbol of the pages says ".US" itself (P1-4 of ChatGPT's
    review of 013bbe3c): QQA.IS.US is a US class share by the page's own
    word, QQA.IS a listing in Istanbul to which the shared normalizer appends
    its default ".US"."""
    return str(symbol or "").strip().upper().endswith(".US")


_VENUES = {"L": "LSE", "KL": "KLSE"}                                # EODHD's own codes of two exchanges that the shared table has under Yahoo's
_UNLISTED = ("IS", "LS")                                             # exchanges of EODHD that the shared table does not list
_KINDS = ("INDX", "FOREX", "COMM", "COM", "FUT", "CRYPTO", "CC", "C", "ETF", "ET", "INDEX", "STOCK", "TICKER")      # what the normalizer's own forms say after the dot: an index, a pair, a future, a coin, a fund


def venue_code(code: str, says_us: bool = False) -> str:
    """The code EODHD's earnings calendar knows for a to_eodhd_symbol code.
    Evidence (calendar_sync run 40498374271, 27 Oct): EODHD rejected every
    '.L' and '.KL' code and the 'X.IS.US' / 'X.LS.US' codes the shared
    normalizer builds for Istanbul and Lisbon (it does not list those
    suffixes, so it appends the default '.US'). EODHD's exchange codes for
    those venues: LSE (exchanges API), KLSE, IS, LS. Anything else comes back
    unchanged - '.T', '.SI' and 'IG.MI' were rejected too, but their EODHD
    codes are not established here.
    says_us (P1-4 of 013bbe3c): the page itself wrote ".US" - the code is a US
    class share's and is not repaired into the foreign listing; the repair is
    for a ".US" that the normalizer introduced."""
    head, _dot, last = code.rpartition(".")                                  # the venue is at the END, however many parts the ticker has: QQA.B.L is QQA-B.L (P1-3 of b989a776)
    ticker, _dot, venue = head.rpartition(".")
    if last == "US" and ticker and venue in _UNLISTED and not says_us:
        return head
    return head + "." + _VENUES[last] if head and last in _VENUES else code


def request_code(symbol: Any, venues: bool = True) -> str:
    """The code under which the calendar's provider is asked about a symbol of
    the pages - '' for one that it is not asked about (no symbol; a Saudi name
    keeps its own code). QQA and QQA.US, QQA.B and QQA.B.US, and - with
    venues, as the calendar's job runs - QQV.L and QQV.LSE are ONE request
    (P1-3 of ChatGPT's review of b3b9da28)."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return ""
    try:
        code = (to_eodhd_symbol(us_class(sym)) or "").strip().upper()
    except Exception:  # noqa: BLE001 - a text that is no symbol has no code
        code = ""
    if not code:
        return ""
    return venue_code(code, explicit_us(sym)) if venues and not is_ksa(sym) else code


def one_word(code: Any) -> str:
    """QQA-B.US and QQA.B.US are one security, QQAB.US is another: the venue is
    the part after the last dot; in what stands before it a dash and a dot are
    the same sign."""
    head, dot, venue = str(code or "").strip().upper().rpartition(".")
    return (head.replace("-", ".") + dot + venue) if dot else venue.replace("-", ".")


def security_key(symbol: Any) -> str:
    """One word for every spelling of one security: of the code that it is
    asked under, else of the symbol itself. '' for no symbol."""
    return one_word(request_code(symbol) or symbol)


def _listing(word: str) -> Tuple[str, str]:
    """(the ticker, the exchange by the provider's code) of a one_word(); no
    exchange where its last part is none that the shared table or the
    provider has: QQA.B is a share class. A last part that says a kind of
    instrument stands in the exchange's place: QQA.INDX and EURUSD.FOREX are
    an index and a pair, never the class INDX of a share."""
    ticker, _dot, last = word.rpartition(".")
    venue = _YAHOO_TO_EODHD_SUFFIX.get(last, _VENUES.get(last, last))
    return (ticker, venue) if ticker and ("." + last in EXCHANGE_SUFFIXES or last in _UNLISTED or last in _KINDS) else (word, "")


def _pair(said: str) -> bool:
    """Whether a name is two currencies or coins with a dash between them, as
    the normalizer writes a pair: EUR-USD, BTC-USD. LINK-WS is a share's."""
    parts = said.split("-")
    return len(parts) == 2 and all(p in FIAT_CODES or p in CRYPTO_COMMON for p in parts)


def names_asked(named: Any, code: Any) -> bool:
    """Whether what an answer calls its security is the security that was
    asked about under `code` (P1-2 and P1-3 of ChatGPT's review of 4872a6e5:
    "Resolve incoming identifiers using the shared security identity and the
    actual request context. A fully identified separate listing must take
    precedence over the bare-ticker interpretation."). A name that says its
    venue is compared as a whole: QQA.L is QQA.LSE, and under QQA-IS.US the
    name QQA.IS is the listing in Istanbul, not the US class share. One that
    says none - QQA, QQA-B - is read by the request that it answers: under
    QQA.TO the name QQA is that listing.
    THE NAME IS TAKEN BY ITS LETTERS, never by what the pages' normalizer
    makes of it (P1-2 and P1-3 of its review of 47d06934). That one reads a
    bare NG as natural gas, PL as platinum and DJI as an index: a share's own
    dividend was another security's. And it drops what it does not know from
    LSE:QQA, QQA.TADAWUL, QQ_A.US and QQA.US? until QQA.US is left: another's
    was the share's own. Here nothing is dropped or repaired, so what is no
    plain name is nobody's.
    AND WHAT IT SAYS IT IS, IT IS (P1-2 of its review of b989a776): a name that
    says an exchange or a kind of instrument is no share class of these
    letters. QQA.INDX in the answer to QQA-INDX.US was taken for one."""
    said = str(named or "").strip()
    if not said or not said.isascii():                                       # another alphabet's i is none of ours
        return False
    said = said.upper()
    if said == str(code or "").strip().upper():                              # the request's own word, whatever kind of thing it asks about
        return True
    if _pair(said):
        return False
    word, (ticker, venue) = one_word(said), _listing(one_word(code))
    return (_listing(word) if "." in said else (word, "")) in ((ticker, venue), (ticker, ""))
