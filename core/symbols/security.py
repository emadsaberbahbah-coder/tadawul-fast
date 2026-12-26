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

import re
from typing import Any, Tuple

from core.symbols.normalize import _YAHOO_TO_EODHD_SUFFIX, CRYPTO_COMMON, EXCHANGE_SUFFIXES, FIAT_CODES, is_ksa, to_eodhd_symbol

__version__ = "1.0.0"
__all__ = ["page_word", "us_class", "explicit_us", "venue_code", "request_code", "one_word", "security_key", "names_asked"]


_SAYS_US = tuple(s[1:] for s, country in EXCHANGE_SUFFIXES.items() if country == "US")      # the suffixes of the shared table that say a US exchange: US, NYSE, N, NASDAQ, OQ ...
_BEFORE = {**dict.fromkeys(("NYSE", "NASDAQ", "OTC", "NYSEARCA", "NYSEAMERICAN", "NYSEMKT", "AMEX", "ARCA", "BATS", "CBOE", "OTCMKTS", "US"), "US"), "LSE": "L", "TSX": "TO", "ASX": "AU", "HKEX": "HK", "SGX": "SI", "B3": "SA", "JSE": "JSE", "DFM": "DFM", "ADX": "ADX",
           "INDEX": "INDX", "INDX": "INDX", "FOREX": "FOREX", "FX": "FOREX", "CRYPTO": "CC", "CC": "CC", "FUT": "FUT", "COMM": "COMM"}      # what the shared normalizer's prefixes say, an exchange or a kind of instrument - and the other names of the US exchanges
_NOISE = ("STOCK", "TICKER", "ETF")                                  # and those that say neither, before a name or behind it: a share or a fund, by its ticker
_SHARE = re.compile(r"[A-Z][A-Z0-9]{0,4}(?:-[A-Z]{1,3})?")           # a ticker with no exchange, with its class or without
_BROKERS = re.compile(r"([A-Z][A-Z0-9]{0,4})[ /]([A-Z])")            # QQA B and QQA/B: a class as a broker writes it
_TERMINAL = re.compile(r"(.+?) US(?: EQUITY)?")                      # QQA US, QQA/B US EQUITY: a US listing as a terminal writes it


def _pair(said: str) -> bool:
    """Whether a name is two currencies or coins with a dash between them, as
    the normalizer writes a pair: EUR-USD, BTC-USD. LINK-WS is a share's."""
    parts = said.split("-")
    return len(parts) == 2 and all(p in FIAT_CODES or p in CRYPTO_COMMON for p in parts)


def page_word(symbol: Any) -> str:
    """A name of the workbook with what it says of its exchange behind it, as
    the pages write it - BEFORE the shared normalizer makes anything of it.
    That one drops the exchange from NYSE:NG and then reads natural gas, and
    from NASDAQ:QQA-L, and then reads London; a share's own dividend was
    another security's (P1-2 of ChatGPT's review of 334dd86e: "Resolve an
    explicit worksheet venue before asset-class inference"). And a ticker with
    nothing beside it is a share of the United States, by the pages' own
    convention, whatever else has the same letters: a lot that a person typed
    as NG, PL, LINK or DJI was no lot of NG.US, and the plan bought the share
    a second time (P1-1 of its review of ecee1f95: "Use the lot's context
    when comparing an unqualified ticker with an explicit US equity"). What
    says that it is something else is left as it is: NG=F, LINK-USD, ^DJI,
    COMM:NG, CRYPTO:LINK, QQA.L. A class as a broker writes it is the
    ticker's own, with the exchange behind it or without: the book's QQA B.US
    and QQA/B.US are QQA-B.US, where the normalizer dropped the space and read
    QQAB.US, another security (P1-1 of its review of ce2e39ae: "recognize the
    broker's class separator in the ticker portion after resolving the
    explicit US venue, before the shared normalizer can remove the space").
    THIS IS FOR THE WORKBOOK'S NAMES ALONE; what a provider's answer calls
    its security is read by names_asked()."""
    word = " ".join(str(symbol or "").upper().split())
    head, colon, rest = word.partition(":")
    says = _BEFORE.get(head.strip(), "") if colon else ""
    if says or colon and head.strip() in _NOISE:
        word = rest.strip()
    terminal = _TERMINAL.fullmatch(word)
    if terminal and says in ("", "US"):
        word, says = terminal[1].strip(), "US"
    named, _dot, last = word.rpartition(".")
    if named and (last in _NOISE or last in _SAYS_US or last == "INDEX"):    # the normalizer drops the last one, and reads a share in DJI.INDEX
        word = named + {"INDEX": ".INDX"}.get(last, "" if last in _NOISE else ".US")
    ticker, _dot, last = word.rpartition(".")
    listed = ".US" if ticker and last == "US" else ""                        # the exchange stands behind the ticker, and the class is the ticker's own
    broker = _BROKERS.fullmatch(ticker if listed else word)
    word = "%s-%s" % broker.groups() + listed if broker else word
    if not word or not says:
        return word + ".US" if _SHARE.fullmatch(word) and not _pair(word) else word
    return word if "." in word and _venue(word.rpartition(".")[2]) == _venue(says) else word + "." + says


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
    return page_word(symbol).endswith(".US")


_VENUES = {"L": "LSE", "KL": "KLSE"}                                # EODHD's own codes of two exchanges that the shared table has under Yahoo's
_UNLISTED = ("IS", "LS")                                             # exchanges of EODHD that the shared table does not list
_KINDS = ("INDX", "FOREX", "COMM", "COM", "FUT", "CRYPTO", "CC", "C", "ETF", "ET", "INDEX", "STOCK", "TICKER")      # what the normalizer's own forms say after the dot: an index, a pair, a future, a coin, a fund


def _venue(last: str) -> str:
    """The provider's own code of the exchange that the last part of a name says."""
    return _YAHOO_TO_EODHD_SUFFIX.get(last, _VENUES.get(last, last))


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
    (P1-3 of ChatGPT's review of b3b9da28). THE EXCHANGE IS TRANSLATED HERE,
    by the shared table, for every ticker: the shared normalizer does it for
    most of them and lets one whose letters are also a coin's or a metal's
    through as it stands, so LINK-B.DE and LINK.B.DE were asked about on two
    exchanges (P1-3 of its review of 334dd86e)."""
    sym = page_word(symbol)
    if not sym:
        return ""
    try:
        code = (to_eodhd_symbol(us_class(sym)) or "").strip().upper()
    except Exception:  # noqa: BLE001 - a text that is no symbol has no code
        code = ""
    if not code:
        return ""
    head, _dot, last = code.rpartition(".")
    if head and last in _YAHOO_TO_EODHD_SUFFIX:
        code = head + "." + _YAHOO_TO_EODHD_SUFFIX[last]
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
    return (ticker, _venue(last)) if ticker and ("." + last in EXCHANGE_SUFFIXES or last in _UNLISTED or last in _KINDS) else (word, "")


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
