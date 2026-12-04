#!/bin/sh
# Runs the interoperability tests between the working tree and an earlier
# version of muxado, in every combination of client and server.
#
#   ./run.sh [base-commit] [go test flags...]
#   ./run.sh -run TestHeartbeat     # flags alone keep the default base
#
# The base version defaults to dfbb577, the last commit before the
# performance work that these tests were written to guard. It is exported
# from git into ./old under a different module path, so that both versions
# can be linked into one test binary. If the base commit is not in the local
# clone (a shallow CI checkout, for example), it is fetched from origin; that
# needs the full commit hash.
set -eu
cd "$(dirname "$0")"

base=dfbb577a73af3b872c2d57ca61752822e4258fac
case ${1-} in
"" | -*) ;;
*)
	base=$1
	shift
	;;
esac

if ! git -C .. cat-file -e "$base^{commit}" 2>/dev/null; then
	git -C .. fetch --quiet --no-tags --depth=1 origin "$base"
fi

rm -rf old
mkdir old
git -C .. archive "$base" | tar -x -C old
rm -rf old/interop
find old -name '*_test.go' -delete
# -i.orig rather than -i: BSD and GNU sed disagree on a bare -i
find old \( -name '*.go' -o -name go.mod \) -exec \
	sed -i.orig 's|golang.ngrok.com/muxado/v2|example.com/muxadoold|g' {} +
find old -name '*.orig' -delete

go vet .
go test -race -count=1 "$@" .
