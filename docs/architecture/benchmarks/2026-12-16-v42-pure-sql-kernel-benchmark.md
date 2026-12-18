# Epic #593 (`v4.2.0`) — Pure-SQL Workflow Kernel Qualification Benchmark (2026-12-16)

## 1. Environment and Reproducibility

- **Branch**: `feat/v42-10-invariants-docs-and-benchmarks` (top of the 10-PR `#593` stack atop `#575` / PR `#591`)
- **Host**: Linux `7.3.8-300.fc45.x86_64`, 13th Gen Intel Core i9-13900K (32 logical CPUs), `.NET SDK 11.0.100` (`net10.0` target, `DOTNET_TieredPGO=0`)
- **Database**: `PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1)` in Docker (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `shared_preload_libraries=pg_stat_statements`, `pg_stat_statements.track=top`, `max_connections=300`)
- **Runtime Dependencies on `LevelUp.Bifrost.Durable`**: Pure PostgreSQL (`Npgsql` + `LevelUp.Bifrost.Schema`); zero Marten and zero Wolverine dependencies.
- **Workloads**:
  1. **Embedded (`BifrostWorkflowBench`, `emb:2048`)**: 3-dispatch order pipeline (`reserve -> capture -> ship`) on a pure-SQL `IHost` (`AddBifrost(...).UsePostgres(connection, schemas).AddAllRoles<PermitAllAccess>(...)`), 4-cell ABBA (`A = UseWorkflowKernel: false` via `DurableRecordStore` + `PostgresDurableMessageTransport`, `B = UseWorkflowKernel: true` via `EmbeddedWorkflowKernelService`), `2,048` measured runs/cell (`6,144` dispatches/cell), `64` warmup runs/cell, `16` concurrent producers, `128` pool slots.
  2. **Server (`BifrostServerBench`, `srv:2048`)**: Same 3-dispatch order pipeline over HTTP/2 loopback (`ServerWorkflowRuntime` -> `Bifrost.Server.Sdk` handler host), 3 consecutive rounds of `2,048` measured runs/round (`6,144` dispatches/round), `64` warmup runs/round, `16` concurrent producers, `128` pool slots.
- **Reproduce Commands**:
  ```bash
  DOTNET_TieredPGO=0 dotnet verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/bin/Release/net10.0/BifrostWorkflowBench.dll \
    "Host=127.0.0.1;Port=5432;Database=bifrost_test;Username=postgres;Password=postgres" \
    --runs 2048 --producers 16 --slots 128 --warmup 64 --abba

  for r in 1 2 3; do
    DOTNET_TieredPGO=0 dotnet verification/benchmarks/postgres-dispatch/BifrostServerBench/bin/Release/net10.0/BifrostServerBench.dll \
      "Host=127.0.0.1;Port=5432;Database=bifrost_test;Username=postgres;Password=postgres" \
      --runs 2048 --producers 16 --slots 128 --warmup 64
  done
  ```

## 2. Release Gate Summary (`G-WFE`, `G-WFE-STMT`, `G-WFS-WAL`)

| Gate | Requirement | Measured (`v4.2.0` Pure-SQL) | Verdict |
|---|---|---|---|
| **`G-WFE`** (`emb:2048` kernel speedup) | `>= 4.65x` over `UseWorkflowKernel = false` | **`5.039x`** (`3,988.5 runs/s` vs `791.5 runs/s`) | **PASS** |
| **`G-WFE-STMT`** (`emb:2048` top-level SQL statements/run) | `<= 0.20` statements/run | **`0.1805`** statements/run (`0.179` / `0.182`) | **PASS** |
| **`G-WFS-WAL`** (`srv:2048` HTTP/2 WAL bytes/run) | `<= 5,400` B/run | **`4,248.5` B/run** median (`4,254.1` B/run mean) | **PASS** |

## 3. Embedded 4-Cell ABBA Breakdown (`emb:2048`, `16` Producers, `128` Slots)

| Cell | Arm (`UseWorkflowKernel`) | Elapsed (`s`) | `runs/s` | `steps/s` | `commits/run` | Top-level `stmts/run` | `WAL B/run` | `db_ms/run` | `store_cpu_ms/run` | `worker_cpu_ms/run` | Fallback records |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `A1` | `false` (`DurableRecordStore`) | `2.6088` | `785.0` | `2,355.0` | `4.5156` | `24.976` | `19,368.1` | `2.282` | `3.3606` | `2.7706` | `2,112` |
| `B1` | `true` (`EmbeddedWorkflowKernelService`) | `0.5070` | **`4,039.4`** | **`12,118.2`** | **`0.0513`** | **`0.179`** | **`4,522.4`** | **`0.209`** | **`0.2323`** | **`0.6114`** | **`0`** |
| `B2` | `true` (`EmbeddedWorkflowKernelService`) | `0.5201` | **`3,937.5`** | **`11,812.5`** | **`0.0518`** | **`0.182`** | **`4,529.2`** | **`0.235`** | **`0.2588`** | **`0.6031`** | **`0`** |
| `A2` | `false` (`DurableRecordStore`) | `2.5665` | `798.0` | `2,394.0` | `3.9932` | `24.838` | `19,367.6` | `2.220` | `3.2909` | `2.9099` | `2,112` |
| **Mean A** | `false` | `2.5877` | `791.5` | `2,374.5` | `4.2544` | `24.907` | `19,367.9` | `2.251` | `3.3258` | `2.8403` | `2,112` |
| **Mean B** | `true` | **`0.5136`** | **`3,988.5`** | **`11,965.4`** | **`0.0516`** | **`0.1805`** | **`4,525.8`** | **`0.222`** | **`0.2456`** | **`0.6073`** | **`0`** |

## 4. Server HTTP/2 Loopback Breakdown (`srv:2048`, `16` Producers, `128` Slots)

| Round | Elapsed (`s`) | `runs/s` | `steps/s` | `commits/run` | Top-level `stmts/run` | `WAL B/run` | `db_ms/run` | `store_cpu_ms/run` | `worker_cpu_ms/run` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `1` | `0.4573` | `4,478.3` | `13,434.9` | `0.0112` | `0.357` | `4,248.5` | `0.250` | `0.2751` | `1.4532` |
| `2` | `0.5518` | `3,711.2` | `11,133.6` | `0.0107` | `0.375` | `4,246.1` | `0.313` | `0.3436` | `1.5948` |
| `3` | `0.5248` | `3,902.8` | `11,708.4` | `0.0117` | `0.269` | `4,267.7` | `0.275` | `0.3031` | `1.4902` |
| **Median** | `0.5248` | **`3,902.8`** | **`11,708.4`** | **`0.0112`** | **`0.357`** | **`4,248.5`** | **`0.275`** | **`0.3031`** | **`1.4902`** |
| **Mean** | `0.5113` | **`4,030.8`** | **`12,092.3`** | **`0.0112`** | **`0.334`** | **`4,254.1`** | **`0.279`** | **`0.3073`** | **`1.5127`** |
