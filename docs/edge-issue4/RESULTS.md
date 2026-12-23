# Issue #4 — hotfix 0.11.1: evidence and review handoff

## Diagnosis

Exact baseline `0e2898ef233c08b38e5f40029a6179e294f62134` (0.11.0); previous
integrated browser sources at `34e8b60` (manifest 0.10.1). On a synthetic shared
journal we executed the **actual** old `signals.js` + `daily.js` from `34e8b60`
against a row stamped by the new `signals.js` from `0e2898e`, plus old unmarked
snapshot and receipt rows. Result: v11 with no `exporterBuild` or `eventBuilds`,
ordinary `_captureBuild` leaked, both old price rows unmarked. This reproduces
the shape of the supplied report, not a proof of which process actually ran on
the PVZ. [Chrome's update guidance](https://developer.chrome.com/docs/extensions/get-started/tutorial/hello-world#reload-the-extension)
requires extension reload and host-page refresh for content scripts. All files
matching a release on disk is insufficient proof that that release's code is loaded.

Run `node tools/edge-turnover/test-issue4-baseline.mjs` in the checkout to reproduce
the historical source comparison.

## Patch

- Loaded-code build stamp with release test against manifest; producer/writer
  agreement for messages; one handshake per document, no extra marketplace
  request, and direct journal writes omit the marker when the worker is stale.
  Unknown producer stays unknown. No retroactive
  tagging and no change to extraction, ID hashing, v1/v2 packets or spool file.
- Popup queries the authorized extension worker for live build and the daily
  exporter/snapshot-journal protocol markers. Wrong/missing response warns;
  the manual serializer remains available for safe backup. Separate browser
  contexts may be old; mandatory full restart, reload and refresh of host tabs.
- Both current export paths call `shiftExportDocument`, which always emits
  build metadata, never leaks `_captureBuild` and never alters journal rows.
  Completed same-day markers from another/unknown build allow re-export to a
  unique filename (prior file retained); if journal count is smaller, skip and
  warn rather than generate a misleading replacement;
  successful current-build same-day export retains prior cadence.
- Explicit `--recover-mixed-v11` applies only to known legacy daily shape;
  strict default rejects it, live ingress is unchanged. Normalization discards
  only the allowed internal metadata in memory, checks all original fields,
  retains original file digest and row identity, writes nothing in dry-run.

## Supplied original (private, never in the repo or delivery ZIP)

SHA-256 matches Issue #4. Independently counted 3,244 rows: 3,137 labelled
ordinary diagnostics (`0.11.0`), 83 unlabelled observations, 24 unlabelled
capture receipts. Default diagnostics and price import both reject with
`unsupported_fields`. Recovery: all 3,244 rows, 0 duplicates within document;
83 price observations and 249 exact monetary components, 0 fractional/unknown.
Comparison against a separately normalized in-memory reference confirmed
exact normalized rows, observation identities and values. Original hash unchanged.
In an isolated temporary SQLite v5 both diagnostic and price import succeeded,
then replay of the exact source returned `duplicate` in both paths. Final row
counts: 3,137 diagnostic + 83 observation + 24 capture receipt; 83 price
observations, 0 outbox. Database removed by test cleanup. No production writes.

## Regression evidence

- Node autonomous tests: panel, daily, export/popup, native-client,
  price-spool, recovery-group, signals, snapshot-store, snapshots, spool,
  plus new issue4-upgrade, all PASS; hotfix paths stop/auth/scan/recovery/
  deferred/quota/pressure/reserve/cleanup/popup PASS.
- New VM regression uses persisted mixed journal, current/unknown capture
  builds, old completed same-day marker, fresh worker context, actual worker
  message handlers, both price and capture-receipt provenance, session failure
  receipt, default-off Native Messaging and a mismatch warning; mock enabled
  host verifies neither build marker enters native v1/v2 packets; direct
  browser-startup model saves the event unmarked when the old worker cannot
  acknowledge the exporter protocol.
- Scheduler agent-lab discovery: 104 tests PASS (includes loopback and SQLite).
- Python Edge discovery: 39 tests, 38 PASS, 1 historical fixture skip.
  New explicit-recovery malformed/missing markers and row validation cases,
  unchanged live ingress, CLI dry-run/apply/replay (including regenerated clean v11 under a different
  file digest), no duplicate facts queued.
- Quick and **full** synthetic end-to-end shifts PASS. Full: 4,475 ordinary
  diagnostics, 26 capture receipts, 85 prices; 4,000 pending, 85 deferred,
  all 85 observations and 255 exact components in SQLite after draining,
  replay after lost ACK does not add a receipt. 475 ordinary and all 26
  capture receipts are journal-only as expected from the bounded spool.
  Physical quota case remains explicitly JSON-only (unchanged earlier
  limitation). These are models with a real local framed Python host/SQLite,
  not registration of Native Messaging in a Windows browser.
- Real Chromium launch attempted twice; failed **before any test ran** with
  `socket() failed: Operation not permitted`. Windows Edge/ThinkCentre not
  available. Real same-profile upgrade script added, syntax checked only;
  exact causal diagnosis and runtime behavior of this candidate still require
  independent browser/Windows execution, not assumed PASS.

### Independent browser validation

From the Git checkout prepare old release directories from the exact history
(e.g. `git archive 34e8b60 tools/edge-turnover/shift` and `git archive 0e2898e tools/edge-turnover/shift`
into separate disposable directories). With Playwright and a browser capable
of loading unpacked extensions, run:

```bash
node tools/edge-turnover/test-upgrade-browser.cjs /path/to/old/tools/edge-turnover/shift /path/to/intermediate/tools/edge-turnover/shift
```

Optional `EDGE_TEST_EXECUTABLE` points to the specific local Chromium binary;
`EDGE_TEST_CHANNEL` defaults to `chromium`. Script only uses new isolated
profile/temp files and synthetic route responses. It checks same extension ID,
reports generation during in-place copy, restarts through the three versions,
checks journal retention, price/receipt versions, manual and daily downloads,
and final restart. On ThinkCentre use a separate test profile; record actual
Edge version and how the extension was reloaded. Do not remove the production
profile, enable Native Messaging, or access live OZON for this test.

## Deployment boundary

Candidate only. No commit/push/deployment/merge or external requests were
made by this work. Review then confirm real browser/Windows lifecycle before
installing. The 22 December file can be recovered independently of the
browser hotfix with a scoped local test database.
