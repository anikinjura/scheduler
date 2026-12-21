# R1 validation
- [x] Reviewed b06c3f7 Sender, LoopbackTransport, Operations, Health, and inherited common KPI/Camera/Edge queue paths.
- [x] Per-bound-queue monotone deadline is stored in the queue SQLite transaction domain; checked under BEGIN IMMEDIATE before claim/reclaim. A restart, later ACK, or a shorter competing hold cannot clear the deadline. Rate limit without a usable Retry-After uses base retry duration; HTTP-date and delta parsing remain compatible.
- [x] Five new OperationsStore + Sender tests and eight pre-existing Sender tests passed. Covers 401, 429, concurrent max, sibling device isolation, hold persisted before an interrupted settlement, ACK after hold.
- [ ] No production network, Windows service, or live Corteza run.

The table is additive; schema version and queued message bytes are unchanged. Isolation matches the physical send queues: common stream, operations stream/device, or bound health database. The hold is wall-clock and does not cancel requests that already acquired leases or guarantee crash durability before a response is saved. An unwriteable queue cannot durably persist a hold; the cycle fails rather than reporting saved state. Generic in-memory injected stores retain in-process pause.
