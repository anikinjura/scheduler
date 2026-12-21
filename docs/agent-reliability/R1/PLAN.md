# R1
Base b06c3f7. Existing shared Sender only holds in memory; every production-capable SQLite store has guarded claim and scoped writes. Decompose into (1) durable scoped monotone hold integrated with the claim transaction, (2) sender retry/auth integration and real persistence regression.
