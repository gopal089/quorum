#!/usr/bin/env bash
# Runs a five-node Quorum cluster on this machine, without Docker.
#
#   scripts/cluster.sh start          build, then start nodes 1-5
#   scripts/cluster.sh status         every node's role, term, commit index, ...
#   scripts/cluster.sh kill-leader    SIGKILL the current leader (a crash, no cleanup)
#   scripts/cluster.sh kill N         SIGKILL node N
#   scripts/cluster.sh start-node N   start (or restart) node N
#   scripts/cluster.sh logs N         follow node N's log
#   scripts/cluster.sh fill N         write N keys (k1 ... kN), 8 at a time
#   scripts/cluster.sh stop           stop every node cleanly (SIGTERM)
#   scripts/cluster.sh clean          stop, then delete all data and logs
#
# Node N serves clients on http://127.0.0.1:808N and talks Raft to the
# others on 127.0.0.1:908N. Data and logs live in .cluster/ in the
# repository. bin/quorum-cli talks to these ports by default. Extra
# quorum-server flags for every node go in QUORUM_FLAGS, for example
# QUORUM_FLAGS="-snapshot-every 100" scripts/cluster.sh start.
set -euo pipefail

cd "$(dirname "$0")/.."
DIR=.cluster
BIN=bin
NODES=5
# This cluster is where bin/quorum-cli looks by itself, unless it was told of
# another one.
unset QUORUM_SERVERS QUORUM_CONTROLLERS

http_port() { echo $((8080 + $1)); }
raft_port() { echo $((9080 + $1)); }

join_by_comma() {
	local IFS=,
	echo "$*"
}

peers() {
	local list=() id
	for id in $(seq 1 "$NODES"); do list+=("$id=127.0.0.1:$(raft_port "$id")"); done
	join_by_comma "${list[@]}"
}

client_urls() {
	local list=() id
	for id in $(seq 1 "$NODES"); do list+=("$id=http://127.0.0.1:$(http_port "$id")"); done
	join_by_comma "${list[@]}"
}

build() {
	echo "Building bin/quorum-server and bin/quorum-cli..."
	go build -o "$BIN/quorum-server" ./cmd/quorum-server
	go build -o "$BIN/quorum-cli" ./cmd/quorum-cli
}

check_id() {
	if ! [[ ${1:-} =~ ^[1-9][0-9]*$ ]] || (($1 > NODES)); then
		echo "node must be a number from 1 to $NODES" >&2
		exit 2
	fi
}

pid_of() { cat "$DIR/n$1.pid" 2>/dev/null || true; }

running() {
	local pid
	pid=$(pid_of "$1")
	[[ -n $pid ]] && kill -0 "$pid" 2>/dev/null
}

start_node() {
	local id=$1
	check_id "$id"
	if running "$id"; then
		echo "n$id is already running (pid $(pid_of "$id"))"
		return
	fi
	mkdir -p "$DIR"
	nohup "$BIN/quorum-server" -id "$id" -data-dir "$DIR/data$id" \
		-addr "127.0.0.1:$(http_port "$id")" -raft-addr "127.0.0.1:$(raft_port "$id")" \
		-peers "$(peers)" -client-urls "$(client_urls)" ${QUORUM_FLAGS:-} >>"$DIR/n$id.log" 2>&1 &
	echo $! >"$DIR/n$id.pid"
	echo "started n$id (pid $!) on http://127.0.0.1:$(http_port "$id"), log in $DIR/n$id.log"
}

kill_node() {
	local id=$1
	check_id "$id"
	if ! running "$id"; then
		echo "n$id is not running"
		return
	fi
	kill -9 "$(pid_of "$id")"
	rm -f "$DIR/n$id.pid"
	echo "killed n$id with SIGKILL: no shutdown, no cleanup, like a crash"
}

stop_all() {
	local id pid
	for id in $(seq 1 "$NODES"); do
		if running "$id"; then
			pid=$(pid_of "$id")
			kill -TERM "$pid"
			for _ in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
			echo "stopped n$id"
		fi
		rm -f "$DIR/n$id.pid"
	done
}

wait_for_leader() {
	local id
	for _ in $(seq 1 100); do
		if id=$("$BIN/quorum-cli" -timeout 1s leader 2>/dev/null); then
			echo "n$id is the leader"
			return
		fi
		sleep 0.1
	done
	echo "no leader yet; run '$0 status' in a moment"
}

usage() {
	awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
}

# fill writes keys k1..kN through the first running node, 8 at a time.
# Followers redirect to the leader; curl -L follows, keeping the body.
# During an election nodes answer 503 ("retry"); curl retries those.
fill() {
	local n=${1:?usage: $0 fill N} id url=""
	for id in $(seq 1 "$NODES"); do
		if running "$id"; then url="http://127.0.0.1:$(http_port "$id")"; break; fi
	done
	[[ -n $url ]] || { echo "no node is running" >&2; exit 1; }
	seq 1 "$n" | xargs -P 8 -I{} curl -sf -L -o /dev/null --retry 20 --retry-delay 1 \
		-X PUT --data-binary "value {}" "$url/kv/k{}"
	echo "wrote $n keys through $url"
}

case "${1:-}" in
start)
	build
	for id in $(seq 1 "$NODES"); do start_node "$id"; done
	wait_for_leader
	echo
	"$BIN/quorum-cli" status
	;;
start-node)
	[[ -x $BIN/quorum-server ]] || build
	start_node "${2:-}"
	;;
kill)
	kill_node "${2:-}"
	;;
kill-leader)
	if ! id=$("$BIN/quorum-cli" -timeout 3s leader 2>/dev/null); then
		echo "no leader right now" >&2
		exit 1
	fi
	echo "n$id is the leader"
	kill_node "$id"
	;;
status)
	"$BIN/quorum-cli" status
	;;
logs)
	check_id "${2:-}"
	tail -f "$DIR/n$2.log"
	;;
fill)
	fill "${2:-}"
	;;
stop)
	stop_all
	;;
clean)
	stop_all
	rm -rf "$DIR"
	echo "deleted $DIR"
	;;
*)
	usage
	exit 2
	;;
esac
