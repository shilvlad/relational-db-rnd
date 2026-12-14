#!/usr/bin/env bash
# Run only on a dedicated Linux test host as a non-root user.
set -euo pipefail
umask 077
cd "$(git rev-parse --show-toplevel)"
: "${BENCH_CPUS:?Set BENCH_CPUS to a taskset CPU list}"
: "${BENCH_DATA:?Set BENCH_DATA to an existing test filesystem directory}"
: "${BENCH_OUT:?Set BENCH_OUT to a new result directory}"
PG_BIN="${PG_BIN:-/usr/lib/postgresql/16/bin}"
profile="${BENCH_PROFILE:-full}"
[[ "$profile" == full || "$profile" == smoke ]] || { echo "Invalid BENCH_PROFILE" >&2; exit 1; }
[[ $(id -u) != 0 ]] || { echo "Do not run as root" >&2; exit 1; }
[[ -d "$BENCH_DATA" && ! -e "$BENCH_OUT" ]] || { echo "Invalid data/output directories" >&2; exit 1; }
[[ -z $(git status --porcelain --untracked-files=no) ]] || { echo "Commit changes first" >&2; exit 1; }
BENCH_DATA=$(realpath "$BENCH_DATA")
mkdir -p "$BENCH_OUT"
BENCH_OUT=$(realpath "$BENCH_OUT")
root=$(mktemp -d "$BENCH_DATA/rdb-suite.XXXXXXXX")
cleanup(){
  if [[ -f "$root/pg/postmaster.pid" ]]; then
    "$PG_BIN/pg_ctl" -D "$root/pg" -m fast -w stop || { echo "Stop failed; retained $root" >&2; return 1; }
  fi
  rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir "$root/s"
# Do not inherit credentials, remote DSN, custom server options or service files.
for name in $(compgen -v PG); do
  if [[ $name != PG_BIN ]]; then unset "$name"; fi
done
export PGHOST="$root/s" PGPORT=55432 PGDATABASE=postgres PGUSER=bench
export PATH="$PG_BIN:$PATH"
git rev-parse HEAD > "$BENCH_OUT/commit.txt"
lscpu > "$BENCH_OUT/lscpu.txt"
free -b > "$BENCH_OUT/memory.txt"
lsblk -o NAME,SIZE,ROTA,TYPE,MOUNTPOINTS > "$BENCH_OUT/devices.txt"
findmnt -T "$BENCH_DATA" > "$BENCH_OUT/mount.txt"
uname -a > "$BENCH_OUT/uname.txt"
printf '%s\n' "$BENCH_CPUS" > "$BENCH_OUT/cpus.txt"
printf '%s\n' "$profile" > "$BENCH_OUT/profile.txt"
cmake -S kernel -B "$root/build" -DCMAKE_BUILD_TYPE=Release
cmake --build "$root/build" -j2
for name in concurrent rate; do
  g++ -std=c++20 -O3 -Wall -Wextra -Werror -pthread -Ikernel/include -I"$(pg_config --includedir)" "benchmarks/postgresql/$name.cpp" "$root/build/librdb.a" -L"$(pg_config --libdir)" -lpq -o "$root/$name"
done
g++ -std=c++20 -O3 -Wall -Wextra -Werror -pthread -Ikernel/include benchmarks/postgresql/crash_server.cpp "$root/build/librdb.a" -o "$root/crash-server"
ctest --test-dir "$root/build" --output-on-failure
initdb -D "$root/pg" -A trust --no-locale -U bench
taskset -c "$BENCH_CPUS" pg_ctl -D "$root/pg" -l "$BENCH_OUT/postgres.log" -o "-h '' -k $root/s -p 55432" -w start
run(){ taskset -c "$BENCH_CPUS" python3 "$@"; }
if [[ "$profile" == smoke ]]; then
  run benchmarks/postgresql/run.py --rdb "$root/build/rdb-cli" --rows 64 --ops 2 --trials 1 --local-pg-process --data-dir "$root" --out "$BENCH_OUT/sequential"
  run benchmarks/postgresql/concurrent.py --binary "$root/concurrent" --clients 2 --hot 0 --writes 20 --keys 64 --ops 16 --trials 1 --delay-us 0 --data-dir "$root" --out "$BENCH_OUT/concurrent"
  run benchmarks/postgresql/rate.py --binary "$root/rate" --pg-pid "$(head -1 "$root/pg/postmaster.pid")" --clients 2 --hot 0 --writes 20 --rates 64 --duration 1 --keys 64 --trials 1 --delay-us 0 --data-dir "$root" --out "$BENCH_OUT/rate"
  pg_ctl -D "$root/pg" -m fast -w stop
  run benchmarks/postgresql/crash.py --rdb "$root/build/rdb-cli" --pg-bin "$PG_BIN" --transactions 32 --checkpoints 0 --race-us 0 --trials 1 --data-dir "$root" --out "$BENCH_OUT/crash"
  run benchmarks/postgresql/concurrent_crash.py --rdb "$root/build/rdb-cli" --server "$root/crash-server" --pg-bin "$PG_BIN" --clients 2 --transactions 8 --checkpoints 0 --race-us 0 --trials 1 --data-dir "$root" --out "$BENCH_OUT/concurrent-crash"
else
run benchmarks/postgresql/run.py --rdb "$root/build/rdb-cli" --rows 2000 --ops 500 --trials 5 --local-pg-process --data-dir "$root" --out "$BENCH_OUT/sequential"
run benchmarks/postgresql/concurrent.py --binary "$root/concurrent" --clients 1,2,4,8,16,32 --hot 0,50 --writes 20,100 --keys 2048 --ops 512 --trials 3 --delay-us 0,100 --data-dir "$root" --out "$BENCH_OUT/concurrent"
run benchmarks/postgresql/rate.py --binary "$root/rate" --pg-pid "$(head -1 "$root/pg/postmaster.pid")" --clients 8,16 --hot 0,50 --writes 20,100 --rates 2000,8000 --duration 10 --keys 2048 --trials 3 --delay-us 0 --data-dir "$root" --out "$BENCH_OUT/rate"
pg_ctl -D "$root/pg" -m fast -w stop
run benchmarks/postgresql/crash.py --rdb "$root/build/rdb-cli" --pg-bin "$PG_BIN" --transactions 512 --checkpoints 0,128 --race-us 0,200,1000 --trials 3 --data-dir "$root" --out "$BENCH_OUT/crash"
run benchmarks/postgresql/concurrent_crash.py --rdb "$root/build/rdb-cli" --server "$root/crash-server" --pg-bin "$PG_BIN" --clients 4,8,16 --transactions 64 --checkpoints 0,128 --race-us 0,200,1000 --trials 3 --data-dir "$root" --out "$BENCH_OUT/concurrent-crash"
fi
echo "PASS dedicated suite ($profile): $BENCH_OUT"
