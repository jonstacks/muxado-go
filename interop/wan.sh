#!/bin/sh
# Measures the working tree against the base version over an emulated WAN:
# TLS over real kernel TCP, inside a network namespace whose loopback is
# shaped with netem. Linux only, needs root for the namespace.
#
#   ./wan.sh [netem options]        default: delay 25ms rate 50mbit
#
# The delay applies in each direction, so the default is a 50ms round trip.
# Segmentation offload is switched off and the MTU set to 1500 so that the
# packet counts are those of a real path. Results are printed and written to
# wan.json. Run ./run.sh first: it puts the base version in place.
set -eu
cd "$(dirname "$0")"

netem=${*:-delay 25ms rate 50mbit}
ns=muxado-wan-$$

go test -c -o wan.test .

sudo ip netns add "$ns"
trap 'sudo ip netns del "$ns"' EXIT
sudo ip netns exec "$ns" sh -c "
	ip link set lo up
	ip link set lo mtu 1500
	ip link set dev lo gso_max_segs 1
	ip link set dev lo gso_max_size 1500
	tc qdisc replace dev lo root netem $netem limit 2000
"
sudo ip netns exec "$ns" env WAN_OUT="$PWD/wan.json" \
	./wan.test -test.run 'TestWAN$' -test.v -test.timeout 1h
