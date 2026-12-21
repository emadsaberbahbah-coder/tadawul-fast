"""PR 1320, 175e9c1f. ZQ-26 B/C. Resolve projected keys together before filtering."""
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_e39159f6 import clean_env, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("field", [pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("kind", ["plain", "fold", "compare"])
def test_joint_projection(receipts_on, compact, enabled, field, reverse, kind):
    diagnostic = {"comparisons": 0}

    class Label(str):
        def __hash__(self):
            return hash(self.lower())

        def __eq__(self, other):
            if not isinstance(other, Label):
                return False
            if kind == "compare":
                diagnostic["comparisons"] += 1
                return str.__eq__(self, other)
            return self.lower() == other.lower()

    class Published:
        def __init__(self, text):
            self.text = text

        def __str__(self):
            return self.text if kind == "plain" else Label(self.text)

    a, b = (field, field.upper()) if reverse else (field.upper(), field)
    meta = {Published(a): "first", Published(b): "second", "diagnostic": diagnostic}
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    values = []
    with TestClient(app) as client:
        for i in (0, 1, 2):
            diagnostic["comparisons"] = 0
            out = wire_request(client, body, compact, i)["meta"]
            if i:
                assert out.get(field) not in ("first", "second")
            values.append((out.get(field.upper()), out["diagnostic"]["comparisons"]))
    assert values[0] == values[1] == values[2]
