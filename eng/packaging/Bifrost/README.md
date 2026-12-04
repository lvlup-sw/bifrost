# LevelUp.Bifrost

Typed service authoring, generated roles, and local execution.

This package selects the role dependencies from the Strategos solution.

A host can enable bounded process-local observations on a pool by setting
`LocalPoolLimits.Observation`. Obtain its observer through
`LocalDispatcher.GetPoolObserver(pool)`. The host authorizes the tenant before
calling `SubscribeWork(tenant, invocationId)` or `ReadDeadLetters(tenant)`.
Use `SubscribeScaling()` for pool-wide target changes. Each subscription has
its own drop-oldest buffer and dropped-event counter. Cancelling or disposing
the reader detaches it. Consumers read events outside dispatch locks.

Rejections carry an invocation and admission outcome. Accepted transitions also
carry a work ID. The bounded dead-letter buffer retains the latest failed
attempts and rejections. The default payload setting records only metadata.
Enabling `IncludePayload` retains the submitted object reference until
eviction. Configure this only for observers trusted to inspect the work.
