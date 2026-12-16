#!/bin/sh
set -eu

makefile=$PWD/Makefile
repo=$(mktemp -d)
trap 'rm -rf "$repo"' EXIT
cd "$repo"
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE VERSION MAKEFLAGS MAKEOVERRIDES
export GIT_CONFIG_GLOBAL=/dev/null
git init -q
git config user.name Test
git config user.email test@example.org
commit=$(git commit-tree "$(git mktree </dev/null)" -m release)
git update-ref --no-deref HEAD "$commit"
git tag v1.0.0-beta7
git tag -a libraries/profiler/v1.0.0-beta7 -m module

version=$("$1" --no-print-directory -f "$makefile" version)
if [ "$version" != v1.0.0-beta7 ]; then
	echo "Expected root tag v1.0.0-beta7, got $version" >&2
	exit 1
fi
