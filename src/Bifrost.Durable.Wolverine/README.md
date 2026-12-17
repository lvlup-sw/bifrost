# LevelUp.Bifrost.Durable.Wolverine

Opt-in Wolverine PostgreSQL transactional outbox and durable inbox adapter for `LevelUp.Bifrost.Durable`.

Install this package when workflows emit external `IWorkflowTerminalMessage` envelopes through Wolverine's PostgreSQL transactional outbox (`DatabaseEnvelopeTransaction` + `DurabilityAgent`) or consume inbound Wolverine envelopes with PostgreSQL durable inbox deduplication.
