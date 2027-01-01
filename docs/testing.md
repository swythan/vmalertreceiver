# Integration tests

On Linux or WSL, put `victoria-metrics-prod` and `vmalert-prod` on PATH and run
`bash examples/roundtrip.sh` from the repository root after building the Collector.
The script needs Python 3.10+ and GNU date. Set `COLLECTOR` to override the
binary path. The test writes logs and databases to a temporary directory.

With the Collector built, place the official Windows amd64 VictoriaMetrics
and vmalert binaries in the same directory, using their original release names.
In PowerShell 7, run

```powershell
./examples/roundtrip.ps1 -BinDir C:\path\to\binaries
```

Both scripts need unused local ports 8428, 18428 and 18429. Each starts two
isolated single-node instances and the Collector, replays the same five-minute
window directly and through OTLP, compares the exported samples, then stops
its processes. Windows data and logs remain under the ignored `_build/test-*` directory.
The replay covers recording rules.

## Live alert lifecycle and staleness (Linux or WSL)

Use the same binaries as the replay test, Go, and a locally built Collector.
The integration test was verified with VictoriaMetrics and vmalert v1.159.0
and Collector Builder v0.167.0. From the repository root run

```sh
go test -tags integration -count=1 -timeout 2m -v ./integration
```

The test uses fresh storage and dynamically chosen loopback ports. It starts
one vmalert and VictoriaMetrics pair for direct writes and another pair for
writes through the Collector and OTLP. Both evaluate the same time-limited
rule for two instances at two-second intervals. Notifications go to vmalert's
blackhole notifier. Allow about 75 seconds for the two runs on an idle machine.

After both stores show pending alerts, the test restarts both evaluators.
It checks the restored flag and original activation time via the vmalert API,
then queries VictoriaMetrics before and after firing and resolution. It checks
the disappearance of the recording series and the stale markers for pending
and firing ALERTS, ALERTS_FOR_STATE and the recording rule. A separate Snappy
write injects ordinary and stale NaNs explicitly because instant queries
filter ordinary NaNs. Only the stale marker should end the previous value's
visibility. The test compares exported labels, timestamps and values across
both paths after applying the scoped relabeling rule on the OTLP side.

Both evaluators align to the same two-second clock and finish sending the
same pending evaluation before shutdown. The normal case restarts both
evaluators together. The staggered case delays
the second launch by 2.2 seconds to cross a two-second evaluation boundary.
For each rule, the test reads the evaluation timestamps from vmalert's rule
API before shutdown and after restart. Only ticks strictly between those
evaluations qualify as missed. At such ticks the comparison allows exactly
the pending samples that the stopped rule would have repeated for both
instances.

A backward clock adjustment can make one evaluator run the same tick twice.
The test checks the exact number of stored copies against each rule's
evaluation history before comparing the two paths. Transition markers still
occur once. Labels, timestamps, values and activation times must match.
Regression tests cover missing samples, unexplained duplicates and a missing
copy from a repeated evaluation.

Set `COLLECTOR` to an absolute binary path to override the default. The test
stops its child processes and keeps the logged temporary directory on failure.
