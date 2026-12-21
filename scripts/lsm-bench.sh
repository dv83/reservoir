#!/bin/bash
# Benchmark used for add-lsm-storage task 5.1 (results in its design.md).
# usage: scripts/lsm-bench.sh <name> <port> [server args...]
#   scripts/lsm-bench.sh lsm-64MB 7403 --storage=lsm --lsm-dir=lsm --max-memory=67108864
# PIPE (default 16) sets pipelining, N (default 2500000) requests per phase.
R=$(realpath "${RESERVOIR_BIN:-./reservoir}")
D=${BENCH_DIR:-/tmp/reservoir-bench}/data-$1; rm -rf $D; mkdir -p $D
name=$1; port=$2; shift 2
cd $D
$R --port $port --ui-port "" --log-level=error --connection-rate-limit=0 "$@" >$D/server.log 2>&1 & P=$!
sleep 1.5
rss() { awk '/VmRSS/{printf "%d", $2/1024}' /proc/$P/status; }
peak() { awk '/VmHWM/{printf "%d", $2/1024}' /proc/$P/status; }
bm() { redis-benchmark -p $port -t $1 -n ${N:-2500000} -r 2500000 -d 32 -c 50 -P ${PIPE:-16} --csv 2>/dev/null | grep -E "^\"$(echo $1|tr a-z A-Z)\"" | awk -F, '{gsub(/"/,""); printf "%s %.0f rps p50 %s p99 %s", $1, $2, $5, $7}'; }
s=$(bm set); r1=$(rss)
g=$(bm get); r2=$(rss)
keys=$(redis-cli -p $port info | grep -o 'keys=[0-9]*' | cut -d= -f2)
echo "$name | keys=$keys | $s | RSS after SET ${r1}MB | $g | RSS after GET ${r2}MB | peak $(peak)MB | disk $(du -sm $D | cut -f1)MB"
kill $P; wait $P 2>/dev/null
