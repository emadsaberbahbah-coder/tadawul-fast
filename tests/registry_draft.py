"""The operating registry as a draft, also after it was frozen (config/operating_registry_v1.json).

The suites of the plan, the calendar, the receipt and the ledger were written while the registry was a draft: a day of theirs is a rehearsal. On
25 December a copy of the tree was frozen for a trial and the whole line was run on it: 486 cases failed, for their 4 January had become a day of
record under settings that are not theirs. The request that freezes the registry has to pass every one of them. So they read this draft, by the
fixture in tests/conftest.py; what a frozen registry does is tested on registries that the tests freeze themselves.
"""
import copy
import json
from pathlib import Path

PATH = Path(__file__).resolve().parents[1] / "config" / "operating_registry_v1.json"


def data(reg=None):
    """The registry without what the freeze has set (scripts/freeze_registry.py)."""
    reg = copy.deepcopy(json.loads(PATH.read_text(encoding="utf-8")) if reg is None else reg)
    if reg["status"] != "draft":
        reg.pop("frozen_from", None)
        reg.update(status="draft", version="0.0.0", frozen_on=None, settings=None, parents={f: None for f in reg["parents"]})
    return reg


def text():
    """Its own text while it is a draft."""
    own = PATH.read_text(encoding="utf-8")
    return own if json.loads(own)["status"] == "draft" else json.dumps(data(), ensure_ascii=False, indent=2) + "\n"
