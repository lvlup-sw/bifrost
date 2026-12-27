// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>A resolved profile with short times.</summary>
internal static class TestProfile
{
    public static string Json(int timeoutS = 30, int settleMs = 200) => string.Create(CultureInfo.InvariantCulture, $$"""
        {
          "contract": {
            "producers": 4, "client_poll_ms": 5, "warmup_runs": 3, "settle_ms": {{settleMs}}, "worker_db_connections": 8,
            "max_executing_handlers": 16, "retry": { "max_attempts": 3, "delay_ms": 0, "fault_every": 10 }
          },
          "session": { "cell_timeout_s": {{timeoutS}}, "min_p99_samples": 100 }
        }
        """);

    public static BenchProfile Load(int timeoutS = 30, int settleMs = 200)
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllText(path, Json(timeoutS, settleMs));
            return BenchProfile.Load(path);
        }
        finally
        {
            File.Delete(path);
        }
    }
}
