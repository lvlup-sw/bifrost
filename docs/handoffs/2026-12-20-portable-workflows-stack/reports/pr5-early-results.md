[
 {
  "status": "done",
  "commit": "f4231d01",
  "filesInCommit": 8,
  "summary": "Task 5.4 is done in one local commit, f4231d01, on wip/pr5-a in ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr5-a. Nothing is pushed. All six clauses of the \"Done when\" line hold. Each has a test in the new file tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.JobContracts.cs, and each test was failed by a broken version of the code (kill probes p1 to p8).\n\nWhat the commit does:\n- **Workers state contracts.** A worker can state its job contracts in discovery with the capability `portable-jobs.v1`. New SDK method: `BifrostHandlerRegistry.AddJobContract`. Such a worker can register without a service document. Registration refuses a contract that states no capability, repeats a job, or has a bad digest. It also refuses a contract whose digests differ from the contract that another deployment of the same tenant states for that job key. This check runs in the registration transaction, after the tenant lock.\n- **Step routing.** `ServerDeploymentRegistry.RouteStepAsync` returns `JobRoute`, a closed type with cases Routed, Unregistered and Refused, a private constructor and a required `Match`. The route comes only from deployment rows:\n  - A run whose deployment pins no contract for the job stays on its own deployment.\n  - Otherwise the step goes to the run's deployment if it serves the job. If not, it goes to the newest deployment that states exactly the pinned contract, one that is not draining first.\n  - A routed worker that is not the run's deployment gets no continuation context. The run's deployment then gives the continuation.\n  - A refused step goes to ReviewRequired with a reason (`JobRouteContractMismatch`, `JobRouteNoDeployment` or `JobRouteDeploymentQuarantined`). It never goes to the default handler address.\n- **Negative cache.** A warm route reads only memory. A miss reads the catalog once. The miss is then kept until the next completed sync of the tenant, with at most 4,096 keys. The same cache now covers standalone job starts for an unknown key, which before read the catalog on every call.\n- **Safe to retire.** A drained deployment is not safe to retire while an unfinished run can still reach a job that it serves and no other deployment serves that job with the pinned contract. The jobs that a run can reach come from the graph of its pinned deployment, starting at its current node.\n- **Quarantine (B-9).** At startup or sync, a stored deployment that does not read or compile is quarantined and logged as a warning (EventId 5401). It serves no start and no step, and the server starts.\n\nHot paths:\n- Workflow step: 0 queries before and after. The change adds one in-memory lookup under the routing lock and allocates nothing.\n- Standalone job start for an unknown key: before, one fingerprint query per call (2,048 in the test). After, at most 2 in 2,048.\n- No SQL or kernel function changed. Migrations 4 to 8 are untouched.\n\nVerification:\n- The build of bifrost.slnx has 0 warnings.\n- Bifrost.Server.Tests: 254 total, 252 passed. The 2 failures are the known sequential-scan cases of hand_off_cross_pool_v1 (`KernelLeaseWriteDecidesAfterItsLock`, cross-pool hand-off), which you said are not mine.\n- Bifrost.Server.Sdk.Tests: 11 of 11 passed.\n- `BASE_SHA=acd63324 scripts/ci/fast-gates.sh` exits 0.\n- src/Bifrost is not touched, so I did not run Bifrost.Tests.\n- I started the test services for pr5-a with `CONTAINER_ENGINE=podman scripts/ci/test-services.sh`. I stopped no other containers.\n\nThe commit has 8 changed files, 1 of them new.",
  "evidence": [
   {
    "clause": "Two deployments serve two steps of one run",
    "holds": true,
    "proof": "Test ServerDeploymentRegistryTests.TwoDeploymentsServeTheTwoStepsOfOneRun. dep-coordinator serves 'charge' and pins the contract of 'ship'. dep-shipper states no service document and serves only 'ship' with the same contract. A run of routed-flow ends Succeeded, still pinned to dep-coordinator, with one 'charge' call on the coordinator and one 'ship' call on the shipper. Kill probe p1 (RouteStep always returns the run's deployment) fails the test: 'Expected Succeeded but received Failed'."
   },
   {
    "clause": "A digest mismatch fails",
    "holds": true,
    "proof": "Test AJobContractDigestMismatchFailsRegistration. After dep-coordinator states the 'ship' contract, a worker that states another digest for ship@1 gets 400 with 'does not match the contract of deployment 'dep-coordinator''. A worker with equal digests gets 201, and the list shows only dep-coordinator and dep-matching. Kill probe p2 (the tenant check removed) fails the test: 'Expected BadRequest but received Created'. The router also matches the pinned contract exactly (all four strings equal), and AStepWithout... shows refused:ContractMismatch for a worker that states no contract."
   },
   {
    "clause": "The default address is never used",
    "holds": true,
    "proof": "Test AStepWithoutAMatchingDeploymentNeverUsesTheDefaultAddress. The server runs with DefaultHandlerBaseUri set to a worker that serves 'ship' and counts its calls. Two cases are checked: (a) the only other 'ship' worker states no contract, which gives ReviewRequired at node 'ship', with 0 calls on that worker and 0 on the default worker; (b) a tenant with no 'ship' worker at all gives ReviewRequired and 0 calls on the default worker. RouteStepAsync gives refused:ContractMismatch and refused:NoDeployment. Kill probe p3 (refusal falls back to the run's deployment) fails the test with Failed instead of ReviewRequired. Kill probe p8 (a refused step goes to the executor with no deployment) fails it: the default worker got 1 call ('Expected to be 0 but found 1')."
   },
   {
    "clause": "2,048 warm starts make at most two catalog queries",
    "holds": true,
    "proof": "Test TwoThousandFortyEightWarmStartsMakeAtMostTwoCatalogQueries. Deployments are registered on a writer replica. On a second, warm replica, 2,048 iterations each run TryResolveWorkflowForNewStartAsync, RouteStepAsync (each routes to dep-shipper) and TryResolveJobDeploymentForNewStartAsync for an unknown job (each returns null). DatabaseSyncQueryCount grows by at most 2. Kill probe p5 (negative cache disabled) fails the test: 'Expected <= 2 but received 2048'. That count is also the behavior before this change for unknown job keys."
   },
   {
    "clause": "A worker for a job after a pending approval is not safe to retire",
    "holds": true,
    "proof": "Test AWorkerForAJobAfterAPendingApprovalIsNotSafeToRetire. A run of gated-flow waits at 'approve' (approve -> charge -> ship). The drained dep-shipper has ActiveWorkflowRuns 0 and ActiveLeasedSteps 0, but IsSafeToRetire is false. The old rule (draining with 0 runs and 0 steps) gave true. After dep-replacement registers with the same 'ship' contract, IsSafeToRetire becomes true and the route goes to dep-replacement. Kill probe p4 (retirement rule disabled) fails the test: 'Expected false but found True'."
   },
   {
    "clause": "A deployment that does not compile is quarantined and the server starts",
    "holds": true,
    "proof": "Test ADeploymentThatDoesNotCompileIsQuarantinedAndTheServerStarts. A deployment row whose service document does not compile is put into bifrost_server.deployment beside a valid dep-good. A new server host on that database starts. QuarantineReason('tenant-quarantine','dep-broken') is not null and is null for dep-good. A start of routed-flow still resolves to dep-good, and RouteStepAsync for a run pinned to dep-broken gives refused:DeploymentQuarantined. The quarantine is also logged at Warning (EventId 5401). Kill probe p6 (rethrow in place of quarantine) fails the test because the host does not start. That is also the behavior before this change (B-9)."
   }
  ],
  "openPoints": [
   "The quarantine is reported in a Warning log and in the internal method QuarantineReason. It is not on the operator status route. My first version added Quarantined and QuarantineReason to ServerDeploymentStatus. That broke ServerBodyFixtureTests.DeploymentStatusFixtureEqualsTheRecord, because the status body is now generated from TypeSpec (DeploymentStatusV1). To put the quarantine on the wire, DeploymentStatusV1 must change in src/Bifrost.Platform.Contracts, with a ContractsVersion bump. That is a priority change, so I kept it out of this commit.",
   "The routed deployment of an attempt is not stored in the database. The design says the router 'records it on the attempt'. The intent payload still names the run's deployment, so ActiveLeasedSteps counts a routed step against the run's deployment. The retirement rule (reachable jobs) still keeps the routed worker from looking safe to retire. Storing it needs a change to the payload or to an attempt table.",
   "Where the pinned contract comes from: a run's contract for a job is the contract that its own deployment's manifest states (jobContracts). This holds until the server runs published format 4 programs (task 5.1). Then the pinned contract should come from the program's schema digests through WorkflowProgramResolver. A run whose deployment states no contract for a job keeps the old behavior: the step goes to the run's deployment.",
   "Runs bound to the in-process catalog ('default', no deployment row) still use the old endpoint path. That path can fall back to DefaultHandlerBaseUri, and many existing tests depend on it. The rule that the default is never used holds for every run pinned to a stored deployment. Removing DefaultHandlerBaseUri completely is a public API break that touches about 10 test files.",
   "Refusal policy: when no deployment can serve a step, the run goes to ReviewRequired, so an operator can register a worker and resume it. The router uses a draining deployment that matches only when no deployment that is not draining matches.",
   "The retirement rule is careful: a Step or Subworkflow node on the path, or an unknown position, counts every job that the run pins. Compensation jobs of all nodes in the workflow also count. This can keep a worker 'not safe' longer than needed for older graphs whose steps the worker dispatches.",
   "New test cases fail, and do not skip, when BIFROST_ALLOCATION_TEST_CONN is not set. This follows the plan rule that a database case that did not run is a failure."
  ],
  "remaining": [
   "Add Quarantined and QuarantineReason to DeploymentStatusV1 in src/Bifrost.Platform.Contracts (TypeSpec, codegen, fixture, ContractsVersion bump). Then show them in ServerDeploymentStatus and add a metric or alert rule for task 5.14.",
   "Store the routed deployment of each attempt in the database, so that drain counters (ActiveLeasedSteps) count a step against the deployment that runs it.",
   "After task 5.1, take the pinned contract of a portable run from its published program (schema digests through WorkflowProgramResolver), not from the manifest of the run's deployment.",
   "Decide whether to remove DefaultHandlerBaseUri and the fallback of the in-process catalog runs. That needs public API removal, a docs update and changes to about 10 test files."
  ]
 },
 {
  "status": "done",
  "commit": "9efe0160",
  "filesInCommit": 16,
  "summary": "Task 5.7 is done in one local commit, 9efe0160, on wip/pr5-a. Nothing is pushed. All five clauses of the \"Done when\" line pass, and each one has a test. Each test failed when I put back the old behavior on purpose (kill probes). Changes: the server checks each worker address against an operator allowlist (AllowedHandlerAddresses) and blocks a refused address before any connection opens. Redirects are off. HMAC keys rotate by key id with an overlap, through the new X-Bifrost-Key-Id header and a set of verification keys on the server and in the SDK. Outside Development, startup fails with an empty allowlist, or with neither mutual TLS nor SingleTenant. SingleTenant refuses every other tenant with 403. A new option, HandlerTrustedRootCertificates, lets the server trust private worker certificates without a custom handler factory, so mutual TLS keeps step sessions. The 2 new public members are recorded in the PublicAPI.Unshipped baselines. Verification: the build of bifrost.slnx has 0 warnings and 0 errors. Bifrost.Server.Tests: 259 total, 257 passed. The 2 failures are the known KernelLeaseWriteDecidesAfterItsLock cross-pool hand-off cases. Bifrost.Server.Sdk.Tests: 11 of 11 passed. `BASE_SHA=f4231d01 scripts/ci/fast-gates.sh` exits 0. src/Bifrost is not touched. No SQL or kernel function changed. Hot paths: workflow steps and hand-offs have the same number of exchanges and statements as before. Each outbound worker request now does one in-memory set lookup when the allowlist is restricted, and none in Development with an empty list. Test services were started with CONTAINER_ENGINE=podman scripts/ci/test-services.sh. I stopped no container.",
  "evidence": [
   {
    "clause": "An address outside the allowlist is refused with no network call",
    "holds": true,
    "proof": "ServerTransportAuthAndFencingTests.AddressOutsideTheAllowlistIsRefusedWithNoNetworkCall (new file tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.Transport.cs). A counting handler factory stands in for the worker. Registration at an address outside the list, or at the right host on another port, gives 400 and the handler sees 0 requests. The allowed origin reaches the handler once. Kill probes: removing the guard, a guard that refuses every address, and a match that ignores the port each fail the test."
   },
   {
    "clause": "A redirect is not followed",
    "holds": true,
    "proof": "ServerTransportAuthAndFencingTests.RedirectFromAWorkerIsNotFollowed. A worker answers discovery with a 307 to another allowed app. Registration gives 400, the redirector sees 1 request and the target sees 0. Kill probe: with AllowAutoRedirect=false removed (the old default, true), the test fails."
   },
   {
    "clause": "Keys rotate with overlap",
    "holds": true,
    "proof": "ServerTransportAuthAndFencingTests.TransportKeysRotateWithOverlap. The server signs with k2 and still accepts k1. Registration succeeds at an overlap worker (signs with k1, accepts k2) and at a rotated worker (k2 only). On the server, a callback signed with k1/id k1, with k2/id k2, or with k2 and no id passes transport verification (it returns 400 for its empty body, not 401). A callback with k1 and no id, with k1 under id k2, or with the unknown id k9 gives 401. The rotated worker refuses k1 with 401. Kill probes: ignoring the verification keys fails the test, and so does not sending the key id header."
   },
   {
    "clause": "Outside development, startup fails with neither mutual TLS nor a named tenant",
    "holds": true,
    "proof": "ServerTransportAuthAndFencingTests.OutsideDevelopmentStartupNeedsMutualTlsOrANamedTenant. In Production with no mutual TLS and no tenant, startup throws OptionsValidationException that names SingleTenant. In Staging with an empty allowlist, it throws and names AllowedHandlerAddresses. In Production with SingleTenant, the server starts, the named tenant gets 200 and another tenant gets 403. In Production with mutual TLS (HandlerClientCertificate and RequireHandlerClientCertificate), the server starts without a tenant. Kill probes: removing the environment rule, removing the single-tenant check, and treating mutual TLS as never set each fail the test."
   },
   {
    "clause": "A run with mutual TLS opens as many streams as one without",
    "holds": true,
    "proof": "ServerFusedStepSessionAndZeroHopStartTests.RunWithMutualTlsOpensAsManyStreamsAsRunWithout (new partial file ServerFusedStepSessionAndZeroHopStartTests.MutualTls.cs). The same three-step run goes over plain h2c and over HTTPS mutual TLS on the present HttpStepExecutor. In the mutual TLS run, the worker requires the server's client certificate and the server trusts the worker's private certificate through HandlerTrustedRootCertificates. Both runs open 1 session and continue it for 2 steps. The worker's certificate check confirms that the server presented its client certificate. Broken control: mutual TLS set up the only way that existed before (HandlerHttpMessageHandlerFactory) opens 0 sessions, and the test detects the difference. Kill probes: ignoring the trusted roots fails the test, and so does turning off sessions when a client certificate is set. Task 5.3 (reusable sessions) is not built."
   }
  ],
  "openPoints": [
   "Breaking startup change outside Development: AllowedHandlerAddresses must not be empty, and the server needs mutual TLS (HandlerClientCertificate and RequireHandlerClientCertificate) or SingleTenant. A host with no IHostEnvironment counts as outside Development. Four existing tests ran a server in the default Production environment. I changed them: ServerTransportAuthAndFencingTests and ServerMemoLeaseLockWaitTests now run in Development, and the Production case in ServerRemediationClustersTests sets SingleTenant='tenant-clean' and an allowlist entry. The bifrost-aspire-server template's Program.cs and the getting-started ServerMode sample do not yet show the new options. A Production host built from the template now fails startup until it sets them.",
   "The tenant of a callback still comes from the lease token, not from the authenticated connection (the mutual TLS identity or the HMAC key id), which DR-12 asks for. SingleTenant is enforced only at ingress tenant resolution (HttpContextBifrostTenantContextAccessor). A callback whose lease token names another tenant is not checked against SingleTenant. A custom IBifrostTenantContextAccessor skips the SingleTenant check.",
   "The allowlist is checked once per request in the outermost handler, not in a connection callback. This is stricter and also covers custom handler factories. When a step request to a refused address fails, the executor gets an HttpRequestException (HandlerAddressRefusedException). Only discovery turns it into a clear 400. A step that resolves to a refused address follows the executor's existing error path for HTTP failures; it does not get its own ReviewRequired reason.",
   "Redirects are off for the default SocketsHttpHandler and for a factory that returns SocketsHttpHandler or HttpClientHandler. Other custom handlers are trusted to follow no redirects themselves.",
   "An inbound request without a key id is verified only with the active signing key. During an overlap, the old key is accepted only when the request names its id. Workers from this release send the id when TransportSigningKeyId is set.",
   "I did not change the SDK's outbound callback client (worker to server). It has no address allowlist, it keeps the default redirect behavior, and it has no custom trust roots for the server's certificate.",
   "New database test cases fail, not skip, when BIFROST_ALLOCATION_TEST_CONN is not set. RunWithMutualTlsOpensAsManyStreamsAsRunWithout takes about 65 s because it does three runs, each with its own private database."
  ],
  "remaining": [
   "Get the callback tenant from the authenticated connection: the mutual TLS identity (a map from certificate to tenant) or the HMAC key id (a map from key id to tenant). Check it against the lease token's tenant and against SingleTenant in ServerStepStore.",
   "Show AllowedHandlerAddresses, SingleTenant, the key ids and HandlerTrustedRootCertificates in the bifrost-aspire-server template and the server guide. Add a 'Breaking:' changelog entry for the new startup rule (task 5.14).",
   "Map a refused worker address on the step path to a ReviewRequired reason instead of an HTTP failure.",
   "Give the SDK's callback client the same rules (no redirects, optional trust roots) if the design wants them in both directions.",
   "The mutual TLS arm of the 5.14 benchmark harness."
  ]
 },
 {
  "status": "done",
  "commit": "b506b6f9",
  "evidence": [
   {
    "clause": "A caller that can only start gets 403 on publish",
    "holds": true,
    "proof": "BifrostServerTests.ACallerThatCanOnlyStartGets403OnPublishAndAPublisherIsServed (tests/Bifrost.Server.Tests/BifrostServerTests.ProgramRoutes.cs). The host sets AuthorizationPolicy=start, ProgramAuthorizationPolicy=publish and OperatorAuthorizationPolicy=operate. A caller with only workflows.start gets 403 on programs:publish, programs:activate, programs:retire and workflows:pause, and portable_program has 0 rows. Control: the same body from a publisher gets 201 (Committed), then Duplicate on a repeat, and activation is idempotent. On the old code the route does not exist (404), so the test fails. Kill probe: a policy delegate that allows all callers makes the test fail ('Expected Forbidden but received Created')."
   },
   {
    "clause": "Publish fails closed with no policy",
    "holds": true,
    "proof": "BifrostServerTests.PublishFailsClosedWhenTheServerHasNoProgramPolicy. The server has no ProgramAuthorizationPolicy. A caller with every grant uses BifrostClient and gets HttpRequestException 403 on PublishProgramAsync, ActivateProgramAsync and RetireProgramAsync, and portable_program has 0 rows. Control: a host on the same database with the policy set stores the program (Committed, 1 row). With no policy the server gives ProgramRegistry a null delegate (ProgramPolicyOf), so the registry refuses every write. Kill probe: an allow-all delegate for the no-policy case makes the test fail ('Expected to throw HttpRequestException')."
   },
   {
    "clause": "A repeated approval returns its first receipt",
    "holds": true,
    "proof": "BifrostServerTests.ARepeatedApprovalReturnsItsFirstReceiptAndAnotherTenantGets404. BifrostClient.DecideApprovalAsync commits (Disposition Committed). The same decisionId and outcome again returns a receipt equal to the first one except for Disposition=Duplicate. The same id with Rejected gives 409, a new id gives 409, and the run is Succeeded. Kill probe: with the replay branch in ServerWorkflowRuntime.DecideTenantApprovalAsync disabled, the test fails ('differs at member Disposition: expected Duplicate but found Committed')."
   },
   {
    "clause": "Another tenant's approval gives 404",
    "holds": true,
    "proof": "Same test. An approver of tenant-approvals-b with the orders.approve grant posts to tenant A's approval and gets 404, and the stored status stays 'Pending'. A tenant-A caller without the grant gets 403. In-test broken control: the route-less DecideServerApprovalAsync, which has no tenant check, decides a second approval of tenant A for actor manager-b (status becomes 'Approved'), and the route refused that with 404 first. Kill probe: with the tenant comparison removed from DecideTenantApprovalAsync, the test fails ('Expected NotFound but received OK')."
   },
   {
    "clause": "Verification: build, full Server.Tests, fast gates",
    "holds": true,
    "proof": "dotnet build bifrost.slnx: 0 warnings, 0 errors. tests/Bifrost.Server.Tests: 262 total, 260 passed. The 2 failures are the known KernelLeaseWriteDecidesAfterItsLock cross-pool hand-off cases (live lease, clock read before the lock). BASE_SHA=9efe0160 scripts/ci/fast-gates.sh exits 0. src/Bifrost is not touched. No SQL or kernel function changed."
   }
  ],
  "openPoints": [
   "SignalPayloadAdmission is not applied on the server signal route. Neither server path can reach it: the server does not yet start or run a published format 4 program (that is task 5.1, which is not on this branch), and it has no PortableFunctions for a run. Each server signal still goes to the worker (EvaluateWaitInputAsync). The previous agent hit the same limit in PR 3. A test could not reach code wired now, so I did not add it (rule: every live decision has a falsifying test).",
   "Activation compares the expected activation with a catalog read, then does the compare-and-set on the digest in activate_program_v1 (2 exchanges). This has an ABA gap: if the service goes A to B to A between the read and the write, a request that expected the first activation of A succeeds against the third. A full fix needs activate_program_v1 to compare-and-set on the activation id. That is a migration 8 kernel function, which this work must not change.",
   "A repeat of an activation for a digest that is already active returns the existing activation id (Duplicate) whatever expectedActivationId says. The receipt then has no previousActivationId.",
   "The program policy is evaluated through IHttpContextAccessor for the current request. The policy gets the operation name (Publish, Activate, Retire, PublishAdapter) as its resource. The registry delegate refuses when the actor of the request is not the principal's actor.",
   "Approval route: when ApprovalAuthorizationPolicy is null it uses AuthorizationPolicy, and it always needs an authenticated actor (401 without one). The node's grant is checked by the kernel against the principal's 'grant' claims (the same claim type as the inspector). A Conflict (409) also covers an approval that timed out or was superseded.",
   "Operator routes (pause, resume, restart) use OperatorAuthorizationPolicy when it is set, and AuthorizationPolicy otherwise, so behavior without the new option does not change. Deployment registration (POST /deployments) has no separate policy yet. DR-12 lists 'register' as a verb with its own policy.",
   "ProgramRegistry.AllowsAsync changed from private to internal. The activate route uses it to ask the policy before its catalog read, so a refused caller learns nothing.",
   "Running scripts/ci/test-services.sh (twice) replaced the services of this checkout (pr5-a) only. The pr3-a services were not touched.",
   "Hot paths: publish 1 exchange, retire 1, activate 2, approval decision 1 read plus the unchanged kernel exchanges (the visit is passed in, so there is no second read), exact approval replay 1 read. Start, signal, step and hand-off are unchanged. Operator routes add one in-memory string choice."
  ],
  "remaining": [
   "Wire SignalPayloadAdmission into the server signal route (DeliverServerSignalAsync: Refused stores nothing; OfferBufferedSignalsCoreAsync: Discard through WaitInput.DiscardSignal) with the adapter from ProgramRegistry.ReadAdapterAsync, after task 5.1 lets the server run a published program. Add a host-level test with a broken control.",
   "Add the schema adapter route (POST adapters:publish, SchemaAdapterPublishRequestV1). The server must canonicalize the body to RFC 8785 bytes before ProgramRegistry.PublishAdapterAsync. CanonicalGraphJson is internal to Bifrost, and Bifrost.Server has no InternalsVisibleTo to it, so this needs a small helper in Bifrost.Durable.",
   "Make activate_program_v1 compare-and-set on the activation id (closes the ABA gap). This is a migration 8 function change for the owner of those functions.",
   "Give deployment registration (POST /deployments) its own policy (DR-12 'register').",
   "Call WorkflowProgramResolver.Invalidate for the tenant after a local program write, when the server host gets a resolver (task 5.1).",
   "Document ProgramAuthorizationPolicy, ApprovalAuthorizationPolicy and OperatorAuthorizationPolicy in the server guide and the bifrost-aspire-server template (task 5.14). Say that the program routes fail closed by default."
  ],
  "filesInCommit": 11,
  "summary": "Task 5.6 is done in one local commit, b506b6f9, on wip/pr5-a (worktree ~/Documents/code/lvlup-sw/strategos/.claude/worktrees/pr5-a). Nothing is pushed. The commit changes 11 files and adds 1 new file.\n\nNew program routes: POST /bifrost/v1/programs:publish, programs:activate and programs:retire, in src/Bifrost.Server/BifrostServerRegistration.cs. They use the TypeSpec bodies (ProgramPublishRequestV1 and the others) and go through ProgramRegistry, which calls publish_program_v1, activate_program_v1 and retire_program_v1. The server now registers its own ProgramRegistry. Its policy comes from the new option BifrostServerOptions.ProgramAuthorizationPolicy, and when that option is not set the registry has no policy, so every program write returns 403 (fail closed).\n\nNew approval route: POST /bifrost/v1/approvals/{approvalId}/decisions. It takes the actor and the grants from the principal. An approval of another tenant gives 404. The same decision id and outcome returns the first receipt with Disposition=Duplicate, and a changed outcome or another decision id gives 409. The route calls the new ServerWorkflowRuntime.DecideTenantApprovalAsync (in ServerWorkflowRuntime.Waits.cs), which returns the closed type ServerApprovalDecision. The old kernel decide path now takes the visit that was already read, so there is no second read.\n\nPause, resume and restart use OperatorAuthorizationPolicy when it is set. ApprovalAuthorizationPolicy selects the policy of the approval route. The client methods PublishProgramAsync, ActivateProgramAsync, RetireProgramAsync and DecideApprovalAsync are in BifrostClient.ServerWorkflows.cs. The PublicAPI baselines of Server and Client (net10 and net11) are updated.\n\nTests are in tests/Bifrost.Server.Tests/BifrostServerTests.ProgramRoutes.cs, one for each clause of \"Done when\", each with a control and a kill probe. Build: 0 warnings. Server.Tests: 260 of 262 passed, and the 2 failures are the known cross-pool cases. Fast gates exit 0.\n\nThe server signal route does not apply SignalPayloadAdmission yet. The server cannot run a published program until task 5.1, so no test could reach that code. It is in \"remaining\"."
 }
]