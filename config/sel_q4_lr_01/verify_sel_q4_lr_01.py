"""Offline numeric verifier for SEL-Q4-LR-01 v1.0.0. Requires NumPy and SciPy.

Without arguments prints numeric references. With a path it verifies the JSON.
Add --simulate for a slower synthetic null check. No network or financial data.
"""
import argparse
from hashlib import sha256
import json
from math import floor, sqrt, isclose
from datetime import date, timedelta
from pathlib import Path

import numpy as np
from scipy.stats import norm, t

LOOKS = (60,120,180,240)
B = 49_999
SEED = 20261218


def indices(n, length):
    pcg = np.random.PCG64(SEED)
    for offset in range(0, B, 512):
        size = min(512, B-offset)
        u = (pcg.random_raw((size,n,2)) >> 11).astype("float64") * 2.0**-53
        uniform = (u[:,:,1]*n).astype("uint16")
        a = np.empty((size,n), dtype="uint8")
        a[:,0] = uniform[:,0]
        for j in range(1,n):
            a[:,j] = np.where(u[:,j,0] < 1/length, uniform[:,j], (a[:,j-1]+1)%n)
        yield a


def schedule():
    prev = 0
    for n in LOOKS:
        total = 2500 if n == 240 else floor((B+1)*norm.sf(norm.isf(.05)/sqrt(n/240)))
        units = total-prev
        prev = total
        min_k = (n+23)//24
        yield {
          "n": n, "min_valid": (95*n+99)//100, "min_active": n//2,
          "min_disjoint": min_k, "max_disjoint": n//20,
          "alpha_units": units, "local_alpha": units/(B+1),
          "cumulative_alpha_units": total, "lower_bound_order": B+1-units,
          "max_exceedances": units-1,
          "t_critical_by_k": {str(k):float(t.isf(units/(B+1),k-1)) for k in range(min_k,n//20+1)},
          "futility_t_by_k": {str(k):float(t.isf(.05,k-1)) for k in range(min_k,n//20+1)} if n<240 else {}
        }



def check_calendar_and_events(manifest):
    """Independently enumerate the two illustrated calendars and the arithmetic fixtures."""
    c = manifest["calendar"]
    assert c["decision_sessions_from_start_one_based"] == [n+30 for n in LOOKS]
    for case in c["illustrations_only"]:
        d = date.fromisoformat(case["formation"])
        grid = []
        while len(grid) < 270:
            if d.weekday() < 5 and d.isoformat() not in c["holidays"]:
                grid.append(d.isoformat())
            d += timedelta(days=1)
        assert grid[0] == case["formation"] and grid[1] == case["entry"]
        assert grid[15] == case["h5_evidence_cut"] and grid[20] == case["h20_first_exit"]
        assert len(case["looks"]) == len(LOOKS)
        for n,look in zip(LOOKS,case["looks"]):
            assert look == dict(n=n,formation=grid[n-1],h20_exit=grid[n+19],cutoff=grid[n+29])
    for q in manifest["outcomes"]["known_answers"]:
        if q.get("expected") == "unresolved":
            continue
        o,c,x = q["entry_open"],q["entry_close"],q["exit_close"]
        d,s = q.get("pre_share_cash",0),q.get("split",1)
        pp = 100*((c/o)*(s*x/(c-d))-1)
        if "expected_pp_fraction" in q:
            a,b = map(float,q["expected_pp_fraction"].split("/"))
            expected = a/b
            other = 100*((s*x+d)/o-1)
            assert isclose(other,q["diagnostic_ex_close_reinvestment_pp"], abs_tol=1e-12)
        else:
            expected=q["expected_pp"]
        assert isclose(pp,expected,abs_tol=1e-12)
    print("Calendar and pricing examples verified")


def run(path=None,simulate=False):
    manifest = json.loads(Path(path).read_text()) if path else None
    if manifest:
        check_calendar_and_events(manifest)
        cfg = manifest["primary"]["inference"]
        assert manifest["version"]=="1.0.0" and cfg["replicates"]==B and cfg["seed"]==SEED
        assert len(cfg["looks"])==len(LOOKS)
    if simulate:
        # All dates active. Both contrasts equal this same zero-mean series.
        # It represents a difficult joint null, not a fitted model of the market.
        z = np.random.default_rng(101).normal(size=(259,4000))
        y = np.lib.stride_tricks.sliding_window_view(z,20,axis=0).mean(axis=-1)
        boot_any, veto_any, stop_any, fut = np.zeros((4,4000),dtype=bool)
    for i,look in enumerate(schedule()):
        n=look["n"]
        hashes={}
        if simulate:
            x=y[:n]
            obs=x.sum(axis=0)
            good=np.ones(4000,dtype=bool)
            negative=good.copy()
        for length in (20,40):
            idx=np.concatenate(list(indices(n,length)))
            assert idx.shape==(B,n) and idx.max()<n
            hashes[str(length)]=sha256(idx.tobytes(order="C")).hexdigest()
            if simulate:
                # For an all-active mean, resampling index counts give centred sums.
                w = np.bincount((idx+np.arange(B)[:,None]*n).ravel(),minlength=B*n).reshape(B,n)
                w = (w-1).astype(np.float64)
                assert (w.sum(axis=1)==0).all()
                for j in range(0,4000,100):
                    seg=slice(j,j+100)
                    err=w@x[:,seg]
                    good[seg] &= (err >= obs[seg]).sum(axis=0)<=look["max_exceedances"]
                    # 2,500th smallest centred mean is above the observed mean.
                    negative[seg] &= (err <= obs[seg]).sum(axis=0)<2500
        look["index_sha256"]=hashes
        if manifest:
            reg=cfg["looks"][i]
            for key,v in look.items():
                if key in ("t_critical_by_k","futility_t_by_k"):
                    assert set(reg[key])==set(v)
                    for k,tc in v.items():
                        assert abs(reg[key][k]-tc)<1e-8
                else:
                    assert reg[key]==v, (n,key,v)
            print(n, "schedule and hashes verified", flush=True)
        else:
            print(json.dumps(look),flush=True)
        if simulate:
            g=x[::20]
            k=len(g)
            ts=g.mean(axis=0)*sqrt(k)/g.std(axis=0,ddof=1)
            screen=good & (ts>look["t_critical_by_k"][str(k)])
            boot_any |= good
            veto_any |= screen
            stop_any |= screen & ~fut
            if n<240:
                fut |= negative & (ts < -look["futility_t_by_k"][str(k)]) & ~stop_any
            print("NULL",n,"cumulative advances / 4000 (bootstrap only, + disjoint, + disjoint and futility) and futility stops",
                  *(int(a.sum()) for a in [boot_any,veto_any,stop_any,fut]),flush=True)
    assert sum(l["alpha_units"] for l in schedule())==2500
    if simulate and manifest:
        note=manifest["validation_note"]
        assert note["paths"] == 4000
        assert (note["bootstrap_only_ever_advance"], note["with_disjoint_ever_advance"],
                note["registered_ever_advance"], note["registered_stop_futility"]) == tuple(
                    int(a.sum()) for a in [boot_any,veto_any,stop_any,fut])


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("protocol",nargs="?")
    parser.add_argument("--simulate",action="store_true")
    args=parser.parse_args()
    run(args.protocol,args.simulate)
