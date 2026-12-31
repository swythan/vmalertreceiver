#!/usr/bin/env bash
# From repository root, with victoria-metrics-prod and vmalert-prod on PATH.
set -euo pipefail
work=$(mktemp -d)
echo "Logs and test data: $work"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait || true
}
trap cleanup EXIT
wait_port() {
  for _ in {1..100}; do
    kill -0 "$1" || return 1
    if (echo >/dev/tcp/127.0.0.1/"$2") 2>/dev/null; then return; fi
    sleep .2
  done
  return 1
}
for port in 8428 18429 18428; do
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "Port $port in use" >&2
    exit 1
  fi
done
for port in 8428 18429; do
  opts=()
  if [[ $port == 8428 ]]; then opts+=(-relabelConfig=examples/relabel.yaml); fi
  victoria-metrics-prod -httpListenAddr=127.0.0.1:$port -storageDataPath="$work/db$port" \
    -memory.allowedBytes=128MB "${opts[@]}" >"$work/vm$port.log" 2>&1 &
  pids+=($!)
  wait_port "$!" "$port"
done
"${COLLECTOR:-_build/otelcol-vmalert}" --config=examples/collector.yaml >"$work/collector.log" 2>&1 &
pids+=($!)
wait_port "$!" 18428
end=$(( $(date +%s) / 60 * 60 - 300 ))
for port in 18429 18428; do
  vmalert-prod -rule=examples/rules.yaml -datasource.url=http://127.0.0.1:18429 \
    -remoteWrite.url=http://127.0.0.1:$port -replay.rulesDelay=0s \
    -replay.timeFrom="$(date -u -d @$((end-300)) +%FT%TZ)" \
    -replay.timeTo="$(date -u -d @$end +%FT%TZ)" >"$work/replay$port.log" 2>&1
done
python3 - <<'PY'
import json, time, urllib.parse, urllib.request

def samples(port):
    params = urllib.parse.urlencode({'match[]': '{__name__=~"service:probe:avg|aggregate_result"}'})
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v1/export?{params}', timeout=5) as response:
        return sorted((json.dumps(row['metric'], sort_keys=True), t, v)
                      for row in map(json.loads, response)
                      for t, v in zip(row['timestamps'], row['values'], strict=True))

for _ in range(20):
    time.sleep(1)
    direct, via = samples(18429), samples(8428)
    if len(direct) >= 10 and direct == via and len({s[0] for s in direct}) == 2:
        print(f'Matched {len(via)} samples across two series')
        break
else:
    raise SystemExit(f'Direct: {direct}\nCollector: {via}')
PY
