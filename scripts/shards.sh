#!/usr/bin/env bash
# Runs a sharded Quorum on this machine, without Docker: a shard controller
# and two data groups, of three nodes each.
#
#   scripts/shards.sh start            build, start all nine nodes, join both groups
#   scripts/shards.sh status           every node, and who serves how many shards
#   scripts/shards.sh cli ...          run bin/quorum-cli on it, for example:
#   scripts/shards.sh cli put color blue
#   scripts/shards.sh cli get color
#   scripts/shards.sh cli query        which group owns which shards
#   scripts/shards.sh fill N           write N keys (k1 ... kN), 8 at a time
#   scripts/shards.sh kill-leader C    SIGKILL the leader of cluster C (a crash)
#   scripts/shards.sh kill NODE        SIGKILL one node
#   scripts/shards.sh start-node NODE  start (or restart) one node
#   scripts/shards.sh logs NODE        follow a node's log
#   scripts/shards.sh stop             stop every node cleanly (SIGTERM)
#   scripts/shards.sh clean            stop, then delete all data and logs
#
# The clusters C are c (the shard controller), g1 and g2 (the data groups),
# and their nodes are c-1, c-2, c-3, g1-1, ..., g2-3. Clients reach them on
# 127.0.0.1, on ports 8701-8703, 8711-8713 and 8721-8723; for Raft they use
# the same ports plus 1000. Data and logs live in .shards/ in the
# repository. Extra quorum-server flags for every node go in QUORUM_FLAGS.
set -euo pipefail

cd "$(dirname "$0")/.."
DIR=.shards
BIN=bin
CLUSTERS="c g1 g2"
IDS="1 2 3"

http_port() {
	case "$1" in
	c-*) echo "870${1#c-}" ;;
	g1-*) echo "871${1#g1-}" ;;
	g2-*) echo "872${1#g2-}" ;;
	esac
}
raft_port() { echo $((1000 + $(http_port "$1"))); }

# list C FORMAT prints FORMAT for each node of cluster C, separated by
# commas. In FORMAT, ID, HTTP and RAFT stand for the node's ID and ports.
list() {
	local id item out=""
	for id in $IDS; do
		item=${2//ID/$id}
		item=${item//HTTP/$(http_port "$1-$id")}
		item=${item//RAFT/$(raft_port "$1-$id")}
		out+=${out:+,}$item
	done
	echo "$out"
}
urls() { list "$1" "http://127.0.0.1:HTTP"; }

cli() { "$BIN/quorum-cli" -controllers "$(urls c)" "$@"; }

build() {
	echo "Building bin/quorum-server and bin/quorum-cli..."
	go build -o "$BIN/quorum-server" ./cmd/quorum-server
	go build -o "$BIN/quorum-cli" ./cmd/quorum-cli
}

check_cluster() {
	case "${1:-}" in
	c | g1 | g2) ;;
	*)
		echo "the cluster must be c, g1 or g2" >&2
		exit 2
		;;
	esac
}

check_node() {
	case "${1:-}" in
	c-[123] | g1-[123] | g2-[123]) ;;
	*)
		echo "the node must be one of c-1, c-2, c-3, g1-1, ..., g2-3" >&2
		exit 2
		;;
	esac
}

all_nodes() {
	local c id
	for c in $CLUSTERS; do for id in $IDS; do echo "$c-$id"; done; done
}

pid_of() { cat "$DIR/$1.pid" 2>/dev/null || true; }

# running says whether a node runs. A pid file can be left over from before a
# reboot, when its number may belong to any other program by now.
running() {
	local pid
	pid=$(pid_of "$1")
	[[ -n $pid && $(ps -p "$pid" -o comm= 2>/dev/null) == *quorum-server ]]
}

start_node() {
	local node=$1 cluster=${1%-*} id=${1##*-} part
	if running "$node"; then
		echo "$node is already running (pid $(pid_of "$node"))"
		return
	fi
	case "$cluster" in
	c) part="-controller" ;;
	*) part="-group ${cluster#g} -controllers $(urls c)" ;;
	esac
	mkdir -p "$DIR"
	# $part and $QUORUM_FLAGS are several flags each: they must be split.
	# shellcheck disable=SC2086
	nohup "$BIN/quorum-server" $part -id "$id" -data-dir "$DIR/data-$node" \
		-addr "127.0.0.1:$(http_port "$node")" -raft-addr "127.0.0.1:$(raft_port "$node")" \
		-peers "$(list "$cluster" "ID=127.0.0.1:RAFT")" \
		-client-urls "$(list "$cluster" "ID=http://127.0.0.1:HTTP")" \
		${QUORUM_FLAGS:-} >>"$DIR/$node.log" 2>&1 &
	echo $! >"$DIR/$node.pid"
	echo "started $node (pid $!) on http://127.0.0.1:$(http_port "$node"), log in $DIR/$node.log"
}

kill_node() {
	if ! running "$1"; then
		echo "$1 is not running"
		return
	fi
	kill -9 "$(pid_of "$1")"
	rm -f "$DIR/$1.pid"
	echo "killed $1 with SIGKILL: no shutdown, no cleanup, like a crash"
}

stop_all() {
	local node stopping=""
	for node in $(all_nodes); do
		if running "$node"; then
			kill -TERM "$(pid_of "$node")"
			stopping+=" $node"
		fi
	done
	for node in $stopping; do
		for _ in $(seq 1 100); do running "$node" || break; sleep 0.1; done
		echo "stopped $node"
	done
	rm -f "$DIR"/*.pid
}

# join adds both groups at once, unless that was done in an earlier start.
join() {
	if cli -timeout 15s query 1 >/dev/null 2>&1; then
		echo "Both groups have joined before."
	else
		echo "Joining both groups:"
		cli join "1=$(urls g1)" "2=$(urls g2)"
	fi
}

# wait_until_serving waits until all nodes of both groups have their
# configuration. Before that, a group answers "wrong group" to everything.
wait_until_serving() {
	local node
	for _ in $(seq 1 100); do
		if serving g1 && serving g2; then return; fi
		for node in $(all_nodes); do
			if ! running "$node"; then
				echo "$node has stopped. The end of its log, $DIR/$node.log:" >&2
				tail -n 3 "$DIR/$node.log" >&2
				exit 1
			fi
		done
		sleep 0.1
	done
	echo "not everything is up yet; run '$0 status' in a moment"
}

serving() {
	local id
	for id in $IDS; do
		curl -s "http://127.0.0.1:$(http_port "$1-$id")/status" | grep -q '"config": 1' || return 1
	done
}

# fill writes keys k1..kN, 8 at a time.
fill() {
	local n=${1:?usage: $0 fill N}
	seq 1 "$n" | xargs -P 8 -I{} "$BIN/quorum-cli" -controllers "$(urls c)" put "k{}" "value {}" >/dev/null
	echo "wrote $n keys"
}

usage() {
	awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
}

case "${1:-}" in
start)
	build
	for node in $(all_nodes); do start_node "$node"; done
	echo
	join
	wait_until_serving
	echo
	cli status
	;;
start-node)
	check_node "${2:-}"
	[[ -x $BIN/quorum-server ]] || build
	start_node "$2"
	;;
kill)
	check_node "${2:-}"
	kill_node "$2"
	;;
kill-leader)
	check_cluster "${2:-}"
	if ! id=$("$BIN/quorum-cli" -servers "$(urls "$2")" leader 2>/dev/null); then
		echo "$2 has no leader right now" >&2
		exit 1
	fi
	kill_node "$2-$id"
	;;
status)
	cli -timeout 3s status
	;;
cli)
	shift
	cli "$@"
	;;
fill)
	fill "${2:-}"
	;;
logs)
	check_node "${2:-}"
	tail -f "$DIR/$2.log"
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
