# Resume managed document work

The sample runs the same offline Agent Framework document handler from a Durable Task activity or a Wolverine durable local queue. Both use the regular typed Strategos dispatcher and bind a fresh asynchronous scope for each attempt. The durable provider retains the original operation ID and input while a restart produces a new local completion ticket. SQLite stores the application effect once per operation ID and rejects conflicting input for an existing operation.

- Durable Task stores the orchestration input and successful activity result. The `agent` CLI reads status and history from Durable Task.
- Wolverine saves the document and its message in one EF Core/SQLite outbox transaction. The handler acknowledges only after the Strategos attempt reports success and the SQLite effect is committed.

The model in this sample is an in-process echo agent. It needs no model credentials. The optional `before` and `after` worker fault points terminate the sample process on either side of its SQLite effect commit.

## Verify with local fixtures

Build the sample and run the SQLite and Wolverine replay checks from the repository root.

```sh
dotnet build -c Release samples/Strategos.ManagedWork
python3 samples/Strategos.ManagedWork/verify-replay.py \
  samples/Strategos.ManagedWork/bin/Release/net10.0/Strategos.ManagedWork.dll --runtime wolverine
```

To verify Durable Task as well, use a fresh local Durable Task Scheduler emulator and its default task hub. Configure `DURABLE_TASK_SCHEDULER_CONNECTION_STRING` for its listening address, for example `Endpoint=http://127.0.0.1:8080;TaskHub=default;Authentication=None`. Run the same verification with `--runtime agent`. The verifier sets the Agent Framework isolated deployment mode and prints the directory holding its temporary databases and process logs. Redelivery waits for the emulator's original activity lease to expire.

The two checks cut the process after local admission and before the SQLite effect, then after the effect and before the durable provider records success. They verify a fresh local ticket, the same durable request, one SQLite effect, and provider settlement. The managed check also reads one scheduled activity and one completion from real orchestration history. The Wolverine check separately forces an EF Core rollback and confirms that both the document and message were rolled back.
