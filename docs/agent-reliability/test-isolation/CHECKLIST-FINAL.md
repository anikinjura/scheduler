# Final checklist (b06c3f7)
- [x] CopyScript imports configuration at collection; environment replacement does not replace cached modules. The old callback test also stubbed the wrapper containing the test-mode guard itself.
- [x] Shutdown harness always runs in a fresh subprocess with its own synthetic INI. No child config/environment escapes to the pytest process.
- [x] Copy callback checks test and production, each with a successful and failing telemetry callback. Real guard is exercised, OS boundary is stubbed, fixture copy/notification ordering and failure exit are checked.
- [x] Combined Copy+Shutdown tests: 10 PASS with a temporary test INI and 10 PASS with a temporary production INI (production config imported at Copy test collection); standalone `(cd tools/agent-lab && python -m unittest -q test_shutdown_safety)`: 1 PASS.
- [ ] Native Windows or real effects intentionally not tested.
