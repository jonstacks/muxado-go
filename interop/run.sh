#!/bin/sh
# Runs the interoperability tests between the working tree and an earlier
# version of muxado, in every combination of client and server.
#
#   ./run.sh [base-commit] [go test flags...]
#
# The base version defaults to dfbb577, the last commit before the
# performance work that these tests were written to guard. It is exported
# from git into ./old under a different module path, so that both versions
# can be linked into one test binary.
set -eu
cd "$(dirname "$0")"

base=dfbb577
if [ $# -gt 0 ]; then
	base=$1
	shift
fi

rm -rf old
mkdir old
git -C .. archive "$base" | tar -x -C old
rm -rf old/interop
find old -name '*_test.go' -delete
find old \( -name '*.go' -o -name go.mod \) -exec \
	sed -i 's|golang.ngrok.com/muxado/v2|example.com/muxadoold|g' {} +

go vet .
go test -race -count=1 "$@" .
