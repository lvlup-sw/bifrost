#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# Optional control. Run from the probe root with a clean, detached optimizer checkout.
measure_optimized_direct() (
    set -euo pipefail
    local opt source scratch project
    source=$(pwd -P)
    opt=$(cd "${1:?Supply the pinned optimizer checkout}" && pwd -P)
    test "$(git -C "$opt" rev-parse HEAD)" = 22bf2033f6e0fa47014feff935abadf42d340c6d
    if git -C "$opt" symbolic-ref -q HEAD || [[ -n $(git -C "$opt" status --porcelain) ]]; then
        echo 'Expected a clean detached checkout.' >&2
        return 1
    fi
    scratch=$(mktemp -d)
    echo "Direct comparison artifacts in $scratch"
    export DOTNET_PROCESSOR_COUNT=4 UseSharedCompilation=false
    for project in src/Bifrost.Generators tests/bifrost-imperative-probe/{Authoring,Packaging}; do
        taskset -c 24-27 dotnet build "$project" -c Release
    done
    cd "$opt"
    taskset -c 24-27 python3 -B - "$source" "$scratch" <<'PY'
from pathlib import Path
import os, subprocess, sys
root=Path.cwd()
source=Path(sys.argv[1]).resolve()
scratch=Path(sys.argv[2]).resolve()
bench=root/'verification/benchmarks/postgres-dispatch'
probe=source/'tests/bifrost-imperative-probe'
fixture=source/'tests/Bifrost.Generators.Tests/Services/ImperativeFlowTests.cs'
def make(name, extra="", generate=True):
    where=scratch/name
    where.mkdir(exist_ok=True)
    target=where/'Sample.csproj'
    base=f"""<Project Sdk="Microsoft.NET.Sdk">
<PropertyGroup><TargetFramework>net10.0</TargetFramework><OutputType>Exe</OutputType><Nullable>enable</Nullable><ImplicitUsings>enable</ImplicitUsings><LangVersion>latest</LangVersion><BifrostServiceRole>Coordinator</BifrostServiceRole></PropertyGroup>
"""
    if generate:
        base+=f"""<ItemGroup>
<ProjectReference Include="{root}/src/Bifrost.Durable/Bifrost.Durable.csproj" />
<Compile Include="{bench}/Shared/WorkflowCensus.cs" />
<Compile Include="{probe}/Controls/Sequential.cs" />
<CompilerVisibleProperty Include="BifrostServiceRole" />
<FrameworkReference Include="Microsoft.AspNetCore.App" />
</ItemGroup>
"""
    target.write_text(base+extra+'</Project>')
    return where
def build(path):
    with (path/'build.log').open('w') as log:
        res=subprocess.run(['dotnet','build','Sample.csproj','-c','Release','-p:EmitCompilerGeneratedFiles=true'],stdout=log,stderr=subprocess.STDOUT,cwd=path)
    if res.returncode:
        print((path/'build.log').read_text()[-2800:]); raise SystemExit(res.returncode)
    print(path)
text=fixture.read_text()
helper=make("Counter",generate=False)
method=text[text.index("    internal static string CounterProgram("):text.index("    private static string[] Live(")]
(helper/'Program.cs').write_text('public class Program { public static void Main() => Console.Write(CounterProgram("first"));\n'+method+'}\n')
build(helper)
body=subprocess.check_output(['dotnet',str(helper/'bin/Release/net10.0/Sample.dll')])
reg=(bench/'BifrostWorkflowBench/Program.cs').read_text()
imports=reg[:reg.index("namespace BifrostWorkflowBench;")]
settings=reg[reg.index("            var graph ="):reg.index('            try\n            {\n                await StartRunsAsync')]
settings=settings.replace('BenchFlow.PoolKey','"billing"').replace('BenchFlow.Jobs.StepV1','SequentialCatalog.Jobs.IncrementV1').replace('BenchFlow','SequentialCatalog')
checks=reg[reg.index('    private static HostActivationCheck Check'):].replace('BenchFlow.NumberSchema','"durable.value"')
app=imports+"""
using Bifrost.ImperativeProbe;
using System.Text.Json.Serialization;
[JsonSourceGenerationOptions(PropertyNamingPolicy=JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(Counter))]
[JsonSerializable(typeof(int))]
internal sealed partial class BenchJson : JsonSerializerContext;
internal static class Program {
    const int WarmupRuns = 64, Slots=128, PollMs=10, runs=64;
    public static async Task Main(string[] args) {
        var connection = args[0];
"""+settings+"""
        Console.WriteLine("digest " + graph.Digest);
        try {
            async Task Start(string prefix) {
                var next = -1;
                await Task.WhenAll(Enumerable.Range(0,16).Select(async _ => {
                    for(int i=Interlocked.Increment(ref next); i<runs; i=Interlocked.Increment(ref next)) {
                        await using var scope = app.Services.CreateAsyncScope();
                        var client = scope.ServiceProvider.GetRequiredService<IWorkflowClient>();
                        var r = await client.StartWorkflowAsync(SequentialCatalog.Workflows.DirectV1, new Counter(0,new DateTimeOffset(2090,1,5,0,0,0,TimeSpan.Zero)), $"{prefix}-{i}");
                        if(r is WorkflowStartResult.Rejected rejected) throw new InvalidOperationException(rejected.Reason.ToString());
                    }
                }));
            }
            await using var db=new NpgsqlConnection(connection);
            await db.OpenAsync();
            async Task<long> Long(string sql) {
                await using var cmd=new NpgsqlCommand(sql,db);
                return (long)(await cmd.ExecuteScalarAsync())!;
            }
            async Task Wait(int wanted) {
                using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(90));
                while (await Long("select count(*) from bifrost_allocation.intent where outcome_kind is not null") < wanted ||
                    await Long("select count(*) from bench_docs.mt_doc_workflowrundocument where data->>'TerminalOutcome' is not null") < wanted)
                    await Task.Delay(5,stop.Token);
            }
            await Start("warm");
            await Wait(64);
            foreach(string sql in new[]{"VACUUM ANALYZE","CHECKPOINT"}) {
                await using var cmd=new NpgsqlCommand(sql,db);
                await cmd.ExecuteNonQueryAsync();
            }
            await Task.Delay(1200);
            long before=GC.GetTotalAllocatedBytes(true);
            long ts=Stopwatch.GetTimestamp();
            await Start("run");
            await Wait(128);
            var ms=Stopwatch.GetElapsedTime(ts).TotalMilliseconds;
            var allocated=GC.GetTotalAllocatedBytes(true)-before;
            await WorkflowCensus.VerifyAsync(connection,128,3,true);
            var success=await Long("select count(*) from bench_docs.mt_doc_workflowrundocument where data->>'TerminalOutcome' in ('Success','"+(int)EdgeKind.Success+"')");
            var total=await Long("select sum(octet_length(data::text))::bigint from bench_docs.mt_doc_workflowrundocument");
            var kernel=await Long("select count(*) from pg_tables where tablename='workflow_run' and schemaname='bifrost_server'");
            if(success!=128) throw new InvalidOperationException("Unexpected terminal count");
            Console.WriteLine($"sample {ms:F3} {64000/ms:F1} {allocated/64.0:F1} {total/128.0:F1} {kernel}");
        }
        finally { await app.StopAsync(); }
    }
"""+checks
b=make('B',f'<ItemGroup><Analyzer Include="{source}/src/Bifrost.Generators/bin/Release/netstandard2.0/*.dll" /></ItemGroup>')
c=make('C',f'<PropertyGroup><DefineConstants>$(DefineConstants);IMPERATIVE_BODY</DefineConstants></PropertyGroup><ItemGroup><Analyzer Include="{probe}/Packaging/bin/Release/netstandard2.0/*.dll" /><Reference Include="ExperimentalAuthoring"><HintPath>{probe}/Authoring/bin/Release/net10.0/ExperimentalAuthoring.dll</HintPath></Reference></ItemGroup>')
(c/'Body.cs').write_bytes(body)
for project in b,c:
    (project/'Program.cs').write_text(app)
    build(project)
PY
    diff -qr "$scratch"/B/obj/Release/net10.0/generated/Bifrost.Generators \
             "$scratch"/C/obj/Release/net10.0/generated/ExperimentalGenerator
    cd verification/benchmarks/postgres-dispatch
    taskset -c 24-27 python3 -B - "$scratch" <<'PY'
from pathlib import Path
import sys, os, subprocess, tempfile
from compare import Postgres
assert not any(k.startswith(('BIFROST_BENCH_', 'BENCH_')) for k in os.environ)
scratch=Path(sys.argv[1]).resolve()
out=Path(tempfile.mkdtemp(prefix="c547-paired-",dir=scratch))
print(out,flush=True)
digests=set()
for index, mode in enumerate('BCCBBCCB'):
    case=out/f"{index+1}-{mode}"; case.mkdir()
    print(case,flush=True)
    pg=Postgres("podman","28-31",case)
    try:
        pg.psql('CREATE DATABASE sample')
        command=['dotnet',str(scratch/mode/'bin/Release/net10.0/Sample.dll'),pg.conn+';Database=sample;Application Name=bifrost-worker;Maximum Pool Size=128']
        try:
            result=subprocess.run(command,capture_output=True,text=True,timeout=180)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f'timeout in {case}') from None
        log=(result.stdout+result.stderr).replace(pg.password,'***')
        print(log[-1600:],flush=True)
        (case/'run.log').write_text(log)
        if result.returncode: raise RuntimeError(f'failed {case}')
        digests.add(log.split('digest ')[1].splitlines()[0])
        if len(digests)!=1: raise RuntimeError('Graph digests differ')
    finally: pg.close()
PY
    test -z "$(git -C "$opt" status --porcelain)"
)

if [[ ${1:-} == --optimized-direct ]]; then measure_optimized_direct "$2"; exit; fi

project="$root/tests/bifrost-imperative-probe/Measurements"
output=${1:-"$project/Results.csv"}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export DOTNET_PROCESSOR_COUNT=4 MSBUILDDISABLENODEREUSE=1 UseSharedCompilation=false
dotnet build "$project" -c Release -p:BifrostMultiTarget=true --artifacts-path "$work"
cpus=${BIFROST_CPU_SET:-0-3}
for major in 10 11; do
  DOTNET_TieredCompilation=0 taskset -c "$cpus" dotnet \
    "$work/bin/Measurements/release_net$major.0/Measurements.dll" \
    "$work/$major.csv" "$(dotnet --version)" "$cpus"
done
{ cat "$work/10.csv"; tail -n +2 "$work/11.csv"; } > "$output"
printf 'Paired observations written to %s\n' "$output"
