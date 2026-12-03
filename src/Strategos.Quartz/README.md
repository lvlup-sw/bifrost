# Strategos Quartz

Register the Strategos PostgreSQL schedule journal before calling `AddStrategosQuartzWake`. Apply the journal and allocation schema changes before host startup. Provision the Quartz schema through the deployment migration owner, or enable `ProvisionQuartzSchema` when initializing a test database.

The adapter installs a clustered periodic wake job for the configured service. Use the same service identity, table prefix, and wake interval on every node. Each wake lets the Strategos journal reconcile its due cursors and record occurrences. The journal owns calendar rules, missed occurrences, and duplicate suppression. Register scheduled delivery through the durable package to admit recorded occurrences.
