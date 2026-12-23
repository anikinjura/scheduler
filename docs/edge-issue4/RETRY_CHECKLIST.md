# Issue #4 / 0.11.2 — review follow-up

Baseline: `c7c025292cded53ba8f50fde82ed03f5c83f5e26`. Codex review comment: https://github.com/anikinjura/scheduler/issues/4#issuecomment-7986779659 .

## Plan and checklist (written before implementation)
- [x] Reproduce loss of original marker and unsafe retry in the real current daily.js under VM (synthetic browser storage/download API).
- [x] Keep completed receipt separate from pending attempt until new download is confirmed complete and exists. Preserve known row count floor across interruption, missing history, restart, journal truncation and later updates. Use unique filename to preserve any older file (including uncertain legacy marker and crash between download and storage write).
- [x] Cover ordinary day cadence, interrupted/missing/nonexistent downloads, journal shrink/restore, retry and late updates, retention only after successful full export; do not touch prices, Native Messaging or SQLite.
- [x] Adapt browser upgrade scenario: explicit Reload on matching extension after update, inspect mismatch before reload, reacquire worker, daily file via exact marker ID (UUID filenames accepted). Bump to 0.11.2 and daily protocol 3; retain snapshot protocol 2; reject stale daily protocol in live handshake.
- [x] Run targeted regression, prior autonomous Node checks, quick shift, Python Edge; document procedure and prepare exact changed-file ZIP. No commit/push/deployment.
- [ ] Real browser execution: attempted, blocked at launch by socket permission. Verify on Codex/ThinkCentre before pilot; no PASS claim.
