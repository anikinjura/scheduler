# Issue #4 — review follow-up: 0.11.2

Baseline `c7c025292cded53ba8f50fde82ed03f5c83f5e26`. [Codex review](https://github.com/anikinjura/scheduler/issues/4#issuecomment-7986779659) confirmed real mixed runtime on Chromium and found that interrupted re-export could overwrite the original full daily file. No production changes.

## Root cause and correction

With the previous actual `daily.js`, the new synthetic regression failed on the second attempt: first `uniquify`, then `overwrite`; the original file sentinel was actually replaced in the modeled download filesystem. The pending marker had erased the previous complete receipt and the count floor. This is separate from capture of prices.

0.11.2 preserves the previous confirmed receipt (`lastComplete`) in the new pending marker, replacing that receipt only when `chrome.downloads.search({id})` confirms `state=complete` and `exists=true`. A missing history item, an interrupted download, or a completed item whose file does not exist is not confirmation. The maximum of the current attempt row count and previous complete count is a floor; a reduced journal blocks a smaller export. Legacy complete or pending markers are still read; unknown legacy history is not fabricated. `uniquify` is used on every daily download, including the first after a missing marker or a failed marker write. Therefore the original can never be overwritten by this code path, even if a download starts and the worker stops before persisting its marker. Normal filename remains unchanged when free; Chromium assigns a suffix on conflict. Later corrected/extended daily copies are separate, and local import remains idempotent. Cleanup of old journal rows still requires a complete matching export; no change to receipt/price transport or storage schema.

Version `0.11.2` (manifest + loaded stamp), daily export interface 3, snapshot interface 2. A stale 0.11.1 daily interface 2 does not pass the compatibility handshake; actual content events still save with unknown provenance when needed. No parser, extraction, spool or Python implementation changes.

## Verified

- Exact previous baseline reproduced original overwrite; new `node tools/edge-turnover/test-daily-recovery.mjs` PASS: interrupted/missing/pending states, download history missing, complete-but-file-absent, worker context restart, previous valid receipt retention, count shrink/restoration, legacy unmarked complete and legacy pending markers, subsequent update and failed marker-write crash window. Original file sentinel remains unchanged; every download uses `uniquify`.
- Prior daily cadence, session receipt handling and seven-day prune tests PASS. Loaded-code protocol tests explicitly reject stale daily protocol 2; new/current or unknown capture marks, popup warning, native v1/v2 packets and default-off transport remain correct.
- 13 autonomous Node suites PASS (including historical baseline reproducer and new retry regression), all 10 previous hotfix scenarios PASS. Quick local end-to-end shift PASS: 85 prices / 255 exact monetary components, retry with lost ACK no additional receipt. Full 4,475-diagnostic stress was passed for 0.11.1, not repeated in this small daily-only change.
- Python Edge discovery: 39 tests, 38 PASS, 1 historic fixture skip. No Python source or production data changed.
- Browser script syntax check PASS. Actual Chromium candidate launch attempted with dedicated temporary profile and historical extension sources; Chromium exited before test with `socket() failed: Operation not permitted`. Real 0.11.2 browser/Windows execution remains **NOT TESTED**. Codex previously verified 0.11.1 on real Chromium with explicit Reload; not claiming equivalent evidence for 0.11.2.

## Repeat real browser check for Codex

Prepare exact tracked historical source directories from Git (separate temporary directories, using `git archive <SHA> tools/edge-turnover/shift`):

- 0.10.1 — `34e8b609f70c54bbf5eac938e14752db08e86526`
- 0.11.0 — `0e2898ef233c08b38e5f40029a6179e294f62134`
- optional 0.11.1 — `c7c025292cded53ba8f50fde82ed03f5c83f5e26`

```bash
node tools/edge-turnover/test-upgrade-browser.cjs /tmp/old/tools/edge-turnover/shift /tmp/intermediate/tools/edge-turnover/shift /tmp/first-fix/tools/edge-turnover/shift
```

Uses one disposable profile/path, copies files in place, closes and restarts browser, probes loaded code before Reload, explicitly clicks Reload only on the confirmed extension card in chrome://extensions, reacquires new aligned worker, and opens fresh synthetic workload tabs. If a browser heals before Reload, log that mixed runtime was not observed rather than claiming reproduction. Legacy popup without a compatibility check is identified by the direct generation probe; on current popup require warning when mismatch and no warning when aligned. Manual download and daily download are checked from actual completed files; daily download uses exact persisted `marker.id` and accepts UUID filenames within the isolated download directory. Confirm all rows and capture stamps retained after final restart. Optional `EDGE_TEST_EXECUTABLE` points to test browser binary; `EDGE_TEST_CHANNEL` defaults to chromium. No live marketplace or operating profile; Windows Edge + Native Messaging still need a separate pilot gate.

Archive and code are candidate only; publish after owner command and deploy only after the actual browser/review gate.
