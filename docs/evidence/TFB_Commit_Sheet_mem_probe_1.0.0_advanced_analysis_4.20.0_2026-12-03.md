# TFB Commit Sheet — core.mem_probe 1.0.0 + advanced_analysis 4.20.0 [MEM] (the Top-10 build reads the worker's memory)

Date: 2026-12-03 (Thursday) · Lane: Render web service · Gate: `TFB_MEM_RELEASE` = off | observe | on, **observe in the code** — it reads and reports, and changes nothing else · Takes effect at the owner's next Render deploy · No Apps Script change · No workflow change

## Why
Owner, 3 Dec 2026 at 09:29 Riyadh, after the external audit of that day: start the improvements, with more checks and analysis before each update. The audit asked for the running cost to come down; the web service's plan is its largest part.

The analysis read the platform's own metrics, events and logs for seven days:

- The service runs two workers. A worker idles small. The first Top-10 build a worker serves adds well over a gigabyte in about a minute, and the memory stays until the worker is recycled.
- The peak was 89 % of the plan's memory. CPU stayed between 3 and 18 % of one core.
- There was no out-of-memory event and no failed instance. Every instance change was a deploy.

The plan one size down has half the memory, and one worker alone peaks near that. So the plan cannot change on today's numbers, and the chart cannot say what would make it fit: it shows the total only, not which part of the build takes the memory, and not how much of what stays is live data.

That last share is the open question. glibc keeps freed heap for reuse and returns it to the operating system only from the top of the heap. A synthetic run on the service's Python (3.11) and on 3.13 gave the same picture: of about 940 MB after a build-and-drop of row copies, about 250 MB went back the moment `malloc_trim(0)` ran (7 ms) and not before. A second run showed `gc.collect()` alone returning 44 MB with nothing to collect, because it also empties the interpreter's free lists, and one object left on a free list keeps its whole arena.

## What
**`core/mem_probe.py` 1.0.0 (new, stdlib only, nothing in it raises)**
- `rss_mb()` reads the process's resident size; `peak_mb()` its highest so far; `heap()` the allocator's used, free-but-held and mapped bytes (`mallinfo2`; None without glibc 2.33 or later); `read()` puts them in one flat reading with the process id, its age and the interpreter's live block count.
- `release()` runs `gc.collect()` then `malloc_trim(0)` and returns the size before and after, what was collected and how long each step took. It frees nothing that is still referenced.
- `schedule_release()` runs it once, a few seconds later, on a daemon timer thread. At most one is pending in a process; a timer that cannot start leaves nothing pending.
- `mode()` reads `TFB_MEM_RELEASE`. Unset, blank or an unknown word is observe, so a typo can neither switch the release on nor switch the reading off. `delay_s()` reads `TFB_MEM_RELEASE_DELAY_S` (5 seconds; 0 to 120).

**`routes/advanced_analysis.py` 4.20.0** — `opportunity_candidates_post` only
- The route reads the resident size after the auth wall (`start`), after the selector pool is collected (`pool`), after the builder (`build`) and at the end (`end`).
- `meta.route.memory` (additive) carries those four sizes, the growth, the peak, the allocator's three figures, the worker's id and age, the build's number in that worker, and the last release's result.
- One log line a build gives the same figures: sizes and counts, the pool's source and row count, no symbol.
- **off**: nothing is read and `meta.route` has no `memory` key, as in 4.19.0.
- **observe**: read and report. Nothing else changes.
- **on**: also, once the response has been sent and the wait has passed, one release runs. What it gave back is logged in its own line and shown on the next build as `memory.last_release`.
- **The wait starts after the response** (review finding on #1147). The first push started the timer inside the handler. With a wait of 0, or a slow serialization, the release could then run while the pool, the body and the payload were still referenced, give back less than it could, and say so in `freed_mb`. The route now queues the release as the response's background task, so the wait starts once the body has gone. `memory.release` says `queued`; a release already pending queues no second one.
- A probe that is not bound, or that raises, costs the caller nothing: the payload is returned without the `memory` key.
- No row, decision, selector input or builder input is touched in any mode.

**Pins and lanes.** `scripts/verify_deployment.py` pins the route at 4.20.0 and the new module at 1.0.0. `tests/test_auth_wall_scope_path.py` and `tests/test_verify_manifest_pins.py` follow. `.github/workflows/ci.yml` runs the new test file in the contract lane, after `tests/test_board_funding_route.py`; its header VERSION line is left as it is on purpose, so this change and the Daily Plan change opened the same day merge in either order without a conflict.

## Evidence
- `tests/test_mem_probe_v100.py`: 30 tests.
  - M1 to M14, the module: the mode words and the default; the bounded wait; the two `/proc` readings from set files; the allocator's figures from a set structure; the release's order, its figures and its failures; one pending release at a time; the real process.
  - R1 to R12, the mounted endpoint with synthetic rows: off reads nothing and adds no key; observe reports the phases and queues nothing; the decision is the same in all three modes; on starts one release with the set wait, and only after the last body chunk has been sent (also with a wait of 0, and behind two `BaseHTTPMiddleware` layers and GZip, as the service has); a pending release queues no second one; the next build shows the last release; the pool mark; an unbound or failing probe; an unread size is not a zero; a caller that fails auth reads nothing; the log lines; the pins.
- Hand mutants: 88 of 88 killed (48 in the module, 40 in the route); all 88 parse. One of them moves the release back inside the handler and is killed by the order of the two events.
- The same 30 tests pass on Python 3.11, the service's runtime, and on 3.13.
- End to end on 3.11, the real route and builder, the real probe and a real timer, a 3,000-row synthetic pool, three builds:
  - observe: the worker ends at 257 MB.
  - on: the worker ends at 143 MB. The three releases gave back 89, 92 and 85 MB; `gc.collect()` took 31 to 58 ms and `malloc_trim` under 7 ms.
  - Before the review fix the first release gave back 39 MB on the same run: the timer had fired while the build's objects were still held.
- The whole suite on the build machine: 8,572 passed, 1 failed. The one failure (`test_l17_tracecontext_rejects_oversized_combined_tracestate`) fails the same way on `main` on that machine and does not touch this change.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings. `scripts/render_env_contract.py --check`: the document is current.

## Not covered
- **How much the release gives back in production.** The synthetic pool is not the engine: the engine keeps its page snapshots on purpose, and those are live data no release returns. The figure that answers it is `freed_mb` in the service's own log, and it exists only with the mode on.
- **The engine's two copies of each row** and the selector's page size are not changed here. They are the next step if the reading shows the growth is live data.
- **The other routes** are not read. The Top-10 build is where the chart's step comes from.
- **`mallinfo2` covers glibc's heap only.** The interpreter's own arenas for small objects are outside it, so the allocator's figures are a part of the resident size, not all of it.
- **The mode is not in the verifier's flag list.** It moves no decision; the Render ENV contract document is unchanged.

## After the merge
Nothing changes until the service is deployed. After the owner's next deploy each Top-10 build writes one line beginning `opportunity memory mode=observe`. Two or three days of those lines say where the gigabyte goes (pool or builder), whether later builds add to it, and how much of it the allocator holds free.

## The owner's steps, in order
1. Deploy (observe is the default; no variable is needed).
2. After the reading: set `TFB_MEM_RELEASE=on` in the service's environment. The lines beginning `opportunity memory release` then give the size before and after.
3. Only then, the one-worker trial and the decision on the plan.

## Rollback
`TFB_MEM_RELEASE=off` in the service's environment (the route then answers as 4.19.0), or `git revert` and a deploy.
