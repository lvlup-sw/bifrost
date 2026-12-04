# Bifrost schema migrations

Install the matching version of `LevelUp.Bifrost.Schema.Tool`. Set `BIFROST_SCHEMA_CONNECTION` to the selected PostgreSQL store. Use the workload database for `allocator`, `effects` and `scheduler`. Apply the allocator first. Use the control, recovery catalog and runner identities for `control`, `catalog` and `runner` respectively. Preserve the independent clusters required by the recovery and worker roles.

Run `bifrost-schema plan STORE` to inspect the database. Review the returned migrations and pass the exact reported target to `bifrost-schema apply STORE MIGRATION`. Both `plan` and `status` run read-only transactions. Apply takes the store migration lock. Recognized objects and legacy ledgers must agree before adoption. An unknown schema or history fails the command. Each apply commits only its own store. After interruption, run the same plan and target again.

Each store keeps an EF history table named `history` in its own `bifrost_STORE_history` schema. Grant the runtime identity schema usage and select on the history and legacy migration tables in addition to its normal DML permissions. Keep DDL privileges with the operator account. Use the existing Marten and Wolverine provisioning step for their provider-owned storage.
