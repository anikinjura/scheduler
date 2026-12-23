# Issue #4 — hotfix 0.11.1

Baseline: `0e2898ef233c08b38e5f40029a6179e294f62134` (dot/agent-lab-sqlite). Reports: daily v11 carries 3137 internal markers but lacks both provenance fields; 83 snapshots and 24 capture receipts unmarked. Codex reports all rows valid when the leaked field is removed. No proof of actual Windows runtime cause yet.

## Tasks and checklist (created before implementation)
- [x] T1 Inspect exact current/prior code and reproduce mixed runtime with actual old daily export and new journal writes; distinguish synthetic evidence from browser/Windows evidence.
- [x] T2 Preserve provenance using loaded code, not just manifest; detect stale runtime, share serializer, keep old events unknown and re-export previous files using journal; preserve queue and passive capture.
- [x] T3 Strict local explicit recovery, original file unchanged, known marks only, same row identities and exact observations; Python tests for both import paths.
- [x] T4 (synthetic) Persisted mixed journal, simulated restarted worker, manual/automatic export functions, version alignment, failure/negative cases, queue safety, old v11 compatibility and actual private-file replay in test SQLite. Full offline shift (4,475 diagnostics / 85 observations) and 104 lab tests PASS.
- [ ] T4 (real browser) Same-profile 0.10.1 → 0.11.0 → 0.11.1 and actual Edge startup/reload. Script provided and syntax checked; Chromium launch denied before test execution, ThinkCentre unavailable. No claim of real MV3 diagnosis or pilot readiness.
- [x] T5 Release README and operator update procedure, version 0.11.1, test limits documented; package contains only the intended changes and an installable copy of the extension. No push or operational rollout.

No network calls to OZON in tests; browser requests mocked. No source production exports, IDs or prices in repository. Windows Edge verification can only be claimed with actual execution.
