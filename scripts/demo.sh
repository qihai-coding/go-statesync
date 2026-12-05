#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
demo_dir=$(mktemp -d)
server_pid=
first_pid=
second_pid=

cleanup() {
    for pid in "$first_pid" "$second_pid" "$server_pid"; do
        if [[ -n "$pid" ]]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    rm -rf -- "$demo_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

go build -o "$demo_dir/server" ./cmd/server
go build -o "$demo_dir/client" ./cmd/client
cert="$demo_dir/server.pem"
key="$demo_dir/server.key"
"$demo_dir/server" -generate-cert -cert "$cert" -key "$key"
"$demo_dir/server" -listen 127.0.0.1:0 -rooms demo -cert "$cert" -key "$key" \
    >"$demo_dir/server.json" 2>"$demo_dir/server.log" &
server_pid=$!

for attempt in {1..100}; do
    if [[ -s "$demo_dir/server.json" ]] || ! kill -0 "$server_pid" 2>/dev/null; then
        break
    fi
    sleep 0.1
done
server_address=$(sed -nE 's/.*"地址":"([^"]+)".*/\1/p' "$demo_dir/server.json")
if [[ -z "$server_address" ]]; then
    cat "$demo_dir/server.log" >&2
    printf 'Server did not announce its address.\n' >&2
    exit 1
fi

"$demo_dir/client" -server "$server_address" -room demo -ca "$cert" \
    -x 1 -pickup 1 -disconnect-after 2s -duration 6s >"$demo_dir/a.json" 2>"$demo_dir/a.log" &
first_pid=$!
"$demo_dir/client" -server "$server_address" -room demo -ca "$cert" \
    -y 1 -duration 6s >"$demo_dir/b.json" 2>"$demo_dir/b.log" &
second_pid=$!

client_failed=0
wait "$first_pid" || client_failed=1
first_pid=
wait "$second_pid" || client_failed=1
second_pid=

player_from() {
    sed -nE 's/.*"玩家":([0-9]+).*/\1/p'
}
first_sample=$(head -n 1 "$demo_dir/a.json")
last_sample=$(tail -n 1 "$demo_dir/a.json")
second_sample=$(tail -n 1 "$demo_dir/b.json")
first_player=$(player_from <<<"$first_sample")
resumed_player=$(player_from <<<"$last_sample")
second_player=$(player_from <<<"$second_sample")

if [[ "$client_failed" != 0 || -z "$first_player" || -z "$second_player" || \
      "$first_player" == "$second_player" || "$first_player" != "$resumed_player" ]] ||
   ! grep -Fq "续接成功：玩家=$first_player，最近操作=1" "$demo_dir/a.log" ||
   [[ "$last_sample" != *'"Pickups":1'* ]]; then
    cat "$demo_dir/a.log" "$demo_dir/b.log" >&2
    printf 'The demo did not verify two players, pickup, and session resume.\n' >&2
    exit 1
fi

printf '\nServer / 服务器\n'
cat "$demo_dir/server.json"
printf '\nClient A before and after resume / 客户端 A 续接前后\n%s\n%s\n' "$first_sample" "$last_sample"
printf '\nClient B / 客户端 B\n%s\n' "$second_sample"
printf '\nSession resume / 断线续接\n'
grep -F '续接成功' "$demo_dir/a.log"
