# C acceptance
- [x] Reviewed authenticated receiver boundary, existing KPI local writer vs legacy failover, and cross-domain helpers.
- [x] Explicit positive principal/foreign-site grant and exact active assignment remain separate mandatory receiver checks. Current authorization is checked before observing stored receipts. Site/site grant comes from installation/receiver configuration, not from claims in the report.
- [x] New local KPI queue pins home at creation. Production additionally requires explicit AGENT_CODE in the expected local INI. An existing unbound, mismatched, or foreign home cannot be guessed or automatically authorized; perform an independently audited migration or prepare a new queue. Existing local collection cannot nominate a different subject. Existing low-level readers and historical failover route remain separate.
- [x] File safety/token helpers moved to neutral agent modules; existing health and KPI public imports remain compatible. Symlink/reparse/hardlink protections retained.
- [x] Synthetic standalone receiver, new grants/revocation test, and local KPI/store checked. No Windows, production, real sources, or remote writes.
