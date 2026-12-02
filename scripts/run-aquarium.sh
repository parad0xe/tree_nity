#!/bin/bash

INIT_FISH_COUNT="${1:-10}"

MAX_FISH_COUNT=30

if [[ ! "$INIT_FISH_COUNT" =~ ^[0-9]+$ ]]; then
	echo "Fish count must be a number" >&2
	exit 1
fi
INIT_FISH_COUNT=$((10#$INIT_FISH_COUNT))

if [ "$INIT_FISH_COUNT" -gt "$MAX_FISH_COUNT" ]; then
    echo "INIT_FISH_COUNT ($INIT_FISH_COUNT) exceeded $MAX_FISH_COUNT"
    exit 1
fi

for bin in ./server ./client ./aquarium ./fish; do
	if [ ! -x "$bin" ]; then
		echo "'$bin' does not exist" >&2
		exit 1
	fi
done

declare -A SERVERS
declare -A AQUARIUMS
declare -A FISHES

SERVER_COUNT=0
AQUARIUM_COUNT=0
FISH_COUNT=0

cleanup() {
	echo "Stopping processes..."

	for pid in "${FISHES[@]}" "${AQUARIUMS[@]}"; do
		kill -STOP "$pid" 2>/dev/null
	done

	local clients=()
	for pid in "${FISHES[@]}" "${AQUARIUMS[@]}"; do
		clients+=($(pgrep -P "$pid"))
	done

	for pid in "${clients[@]}"; do
		kill -TERM "$pid" 2>/dev/null
	done

	local timeout=60
	for pid in "${clients[@]}"; do
		while [[ "$(ps -o stat= -p "$pid")" =~ ^[^Z] ]] && [ "$timeout" -gt 0 ]; do
			sleep 0.1
			((timeout--))
		done
	done

	for pid in "${clients[@]}"; do
		kill -KILL "$pid" 2>/dev/null
	done

	for pid in "${FISHES[@]}"; do
		kill -TERM "$pid" 2>/dev/null
		kill -CONT "$pid" 2>/dev/null
	done

	for pid in "${AQUARIUMS[@]}"; do
		kill -TERM "$pid" 2>/dev/null
		kill -CONT "$pid" 2>/dev/null
	done

	for key in "${!SERVERS[@]}"; do
		if [[ "$key" == *_pid ]]; then
			kill -TERM "${SERVERS[$key]}" 2>/dev/null
		fi
	done

	timeout=100
	while [ -n "$(jobs -pr)" ] && [ "$timeout" -gt 0 ]; do
		sleep 0.1
		((timeout--))
	done
	kill -KILL $(jobs -pr) 2>/dev/null

	wait 2>/dev/null
	echo "Cleanup completed."
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

create_server() {
	local id="server$((++SERVER_COUNT))"
	local output
	output=$(mktemp)

	./server > "$output" &
	local pid=$!

	local timeout=50

	while [ ! -s "$output" ] && [ "$timeout" -gt 0 ]; do
		sleep 0.1
		((timeout--))
	done

	if [ ! -s "$output" ]; then
		echo "Server failed to provide IPC" >&2
		kill "$pid" 2>/dev/null
		rm -f "$output"
		return 1
	fi

	local ipc
	ipc=$(head -n 1 "$output")
	rm -f "$output"

	SERVERS["${id}_ipc"]="$ipc"
	SERVERS["${id}_pid"]="$pid"
}

create_topic() {
	local s_ipc="$1"
	local topic="$2"

	./client "$s_ipc" create "$topic"
}

create_aquarium() {
	local server="$1"
	local topic="$2"
	local subscriber="$3"

	local id="aquarium$((++AQUARIUM_COUNT))"

	setsid ./aquarium ./client "$server" "$topic" "$subscriber" &
	AQUARIUMS["$id"]=$!
}

create_fish() {
	local server="$1"
	local topic="$2"

	local id="fish$((++FISH_COUNT))"

	setsid ./fish ./client "$server" "$topic" &
	FISHES["$id"]=$!
}

create_server || exit 1
S1_IPC="${SERVERS[server1_ipc]}"

create_topic "$S1_IPC" "test" || exit 1
create_aquarium "$S1_IPC" "test" "me"

for ((i = 0; i < INIT_FISH_COUNT; i++)); do
	create_fish "$S1_IPC" "test"
done

wait
