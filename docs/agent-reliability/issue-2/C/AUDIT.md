# P2 shutdown fixture audit
Pinned 32588ad. The destination-timeout and partial-copy tests mock SystemUtils (correct shutdown boundary) but previously expected one call regardless of externally loaded base_config. CopyScript's wrapper closes before the OS boundary in test. Keep timeout, failure notification and exit-code checks in both cases.
