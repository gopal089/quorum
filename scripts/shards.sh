#!/usr/bin/env bash
# Runs a sharded Quorum on this machine, without Docker: a shard controller
# and two or three data groups, of three nodes each.
#
#   scripts/shards.sh start            build, start the controller and two groups, join both
#   scripts/shards.sh status           every node, and who serves how many shards
#   scripts/shards.sh show-move        a tour: a group joins and one leaves, while a client writes
#   scripts/shards.sh add g3           start a group and let it join: shards move to it
#   scripts/shards.sh remove g2        let a group leave, wait until it is safe, shut it down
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
# The clusters C are c (the shard controller), g1, g2 and g3 (the data
# groups), and their nodes are c-1, c-2, c-3, g1-1, ..., g3-3. Clients reach
# them on 127.0.0.1, on ports 8701-8703, 8711-8713, 8721-8723 and 8731-8733;
# for Raft they use the same ports plus 1000. Data and logs live in .shards/
# in the repository. Extra quorum-server flags for every node go in
# QUORUM_FLAGS.
set -euo pipefail

cd "$(dirname "$0")/.."
DIR=.shards
BIN=bin
GROUPS_ALL="g1 g2 g3"
IDS="1 2 3"

http_port() {
	case "$1" in
	c-*) echo "870${1#c-}" ;;
	g[123]-*)
		local group=${1%-*}
		echo "87${group#g}${1#*-}"
		;;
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
	c | g1 | g2 | g3) ;;
	*)
		echo "the cluster must be c, g1, g2 or g3" >&2
		exit 2
		;;
	esac
}

check_group() {
	case "${1:-}" in
	g1 | g2 | g3) ;;
	*)
		echo "the group must be g1, g2 or g3" >&2
		exit 2
		;;
	esac
}

check_node() {
	case "${1:-}" in
	c-[123] | g[123]-[123]) ;;
	*)
		echo "the node must be one of c-1, c-2, c-3, g1-1, ..., g3-3" >&2
		exit 2
		;;
	esac
}

# nodes C ... lists the nodes of some clusters.
nodes() {
	local c id
	for c in "$@"; do for id in $IDS; do echo "$c-$id"; done; done
}

# groups_here lists the groups that have data, or the first two if there is
# no data at all.
groups_here() {
	local g out=""
	for g in $GROUPS_ALL; do
		if ls -d "$DIR"/data-"$g"-* >/dev/null 2>&1; then out+="$g "; fi
	done
	echo "${out:-g1 g2}"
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

# stop_nodes NODE ... stops nodes cleanly and waits until they are gone.
stop_nodes() {
	local node stopping=""
	for node in "$@"; do
		if running "$node"; then
			kill -TERM "$(pid_of "$node")"
			stopping+=" $node"
		fi
	done
	for node in $stopping; do
		for _ in $(seq 1 100); do running "$node" || break; sleep 0.1; done
		rm -f "$DIR/$node.pid"
		echo "stopped $node"
	done
}

# check_alive NODE ... exits with an explanation if one of the nodes has
# stopped right after its start.
check_alive() {
	local node
	for node in "$@"; do
		if ! running "$node"; then
			echo "$node has stopped. The end of its log, $DIR/$node.log:" >&2
			tail -n 3 "$DIR/$node.log" >&2
			echo "If its data is from an older version of Quorum, delete it with: $0 clean" >&2
			exit 1
		fi
	done
}

start_all() {
	local group groups node
	groups=$(groups_here)
	# shellcheck disable=SC2086
	for node in $(nodes c $groups); do start_node "$node"; done
	echo
	sleep 0.3
	# shellcheck disable=SC2086
	check_alive $(nodes c $groups)
	if cli query 1 >/dev/null 2>&1; then
		echo "The groups have joined before."
	else
		echo "Joining both groups:"
		cli join "1=$(urls g1)" "2=$(urls g2)"
	fi
	for _ in $(seq 1 100); do
		if cli query | grep '^Every group has finished' >/dev/null; then break; fi
		# shellcheck disable=SC2086
		check_alive $(nodes c $groups)
		sleep 0.1
	done
	echo
	cli status
}

# need_start exits if the shard controller does not run.
need_start() {
	if ! running c-1 && ! running c-2 && ! running c-3; then
		echo "nothing is running yet; start it with: $0 start" >&2
		exit 1
	fi
}

add_group() {
	local group=$1 node
	need_start
	for node in $(nodes "$group"); do start_node "$node"; done
	sleep 0.3
	# shellcheck disable=SC2046
	check_alive $(nodes "$group")
	echo
	cli join "${group#g}=$(urls "$group")"
}

remove_group() {
	local group=$1 node
	need_start
	if cli status | grep "^group ${group#g}: left .* SAFE TO SHUT DOWN" >/dev/null; then
		echo "$group has left already, and is safe to shut down"
	else
		cli leave "${group#g}" # comes back once the group is safe to shut down
	fi
	# shellcheck disable=SC2046
	stop_nodes $(nodes "$group")
	for node in $(nodes "$group"); do rm -rf "$DIR/data-$node"; done
	echo "deleted the data of $group: there was nothing left in it"
}

# fill writes keys k1..kN, 8 at a time.
fill() {
	local n=${1:?usage: $0 fill N}
	seq 1 "$n" | xargs -P 8 -I{} "$BIN/quorum-cli" -controllers "$(urls c)" put "k{}" "value {}" >/dev/null
	echo "wrote $n keys"
}

# keep_writing appends 1;, 2;, 3;, ... to a key, and to another key each time,
# until the file $DIR/enough is there. Then it says how that went.
keep_writing() {
	perl -MTime::HiRes=time -e '
		my ($enough, @cli) = @ARGV;
		my ($n, $failed, $slowest) = (0, 0, 0);
		open(my $out, ">&", STDOUT);
		open(STDOUT, ">", "/dev/null"); # the client says OK every time
		until (-e $enough) {
			$n++;
			my $start = time;
			$failed++ if system(@cli, "append", "tour" . $n % 20, "$n;") != 0;
			my $took = time - $start;
			$slowest = $took if $took > $slowest;
		}
		printf $out "While the shards moved, a client made %d appends, one after the other.\n", $n;
		printf $out "%s failed. The slowest one took %.0f ms.\n", $failed || "None", 1000 * $slowest;
	' "$DIR/enough" "$BIN/quorum-cli" -controllers "$(urls c)"
}

# count_tokens counts what keep_writing has written, and complains about
# anything that is there twice.
count_tokens() {
	local i
	for i in $(seq 0 19); do cli get "tour$i" 2>/dev/null || true; done | tr ';' '\n' | grep -v '^$' | sort -n | uniq -c |
		awk '{ n++; if ($1 != 1) twice++ } END { printf "%d appends are there, %s of them twice.\n", n, twice ? twice : "none" }'
}

show_move() {
	local n=60 found writer
	if ! running c-1 && ! running c-2 && ! running c-3; then
		build
		start_all
	fi
	if running g3-1 || running g3-2 || running g3-3; then
		echo "group 3 is there already, so the tour cannot show how it joins; run '$0 clean' first" >&2
		exit 1
	fi
	say "1. Some data. Every key is in one of 64 shards, and every shard in one group."
	fill "$n"
	cli query

	say "2. Group 3 joins, while a client keeps writing."
	rm -f "$DIR/enough"
	keep_writing >"$DIR/writer.out" 2>&1 &
	writer=$!
	# shellcheck disable=SC2064
	trap "touch '$DIR/enough'" EXIT
	add_group g3

	say "3. Group 2 leaves. Its nodes have to run until nobody needs them any more."
	remove_group g2

	say "4. What the client has seen of all this:"
	touch "$DIR/enough"
	wait "$writer"
	cat "$DIR/writer.out"
	count_tokens
	found=$(seq 1 "$n" | xargs -P 8 -I{} "$BIN/quorum-cli" -controllers "$(urls c)" get "k{}" | grep -c '^value')
	echo "$found of the first $n keys are there."

	say "5. Two groups again, but not the same ones:"
	cli status
	echo
	echo "Go on with: $0 add g2, $0 kill-leader g3, or $0 clean"
}

say() { printf '\n=== %s\n\n' "$1"; }

usage() {
	awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
}

case "${1:-}" in
start)
	build
	start_all
	;;
start-node)
	check_node "${2:-}"
	[[ -x $BIN/quorum-server ]] || build
	start_node "$2"
	;;
add)
	check_group "${2:-}"
	add_group "$2"
	;;
remove)
	check_group "${2:-}"
	remove_group "$2"
	;;
show-move)
	show_move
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
	# shellcheck disable=SC2046,SC2086
	stop_nodes $(nodes c $GROUPS_ALL)
	;;
clean)
	# shellcheck disable=SC2046,SC2086
	stop_nodes $(nodes c $GROUPS_ALL)
	rm -rf "$DIR"
	echo "deleted $DIR"
	;;
*)
	usage
	exit 2
	;;
esac
