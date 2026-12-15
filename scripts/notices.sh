#!/bin/sh
# Prints the licences of everything the binary contains. Needs cargo-about, jq and a built web/dist.
set -eu
cd "$(dirname "$0")/.."
crates=$(mktemp)
trap 'rm -f "$crates"' EXIT
cargo about generate --locked --fail -m crates/server/Cargo.toml about.hbs -o "$crates"
cat "$crates"
# The frontend's, as Vite found them in the bundle.
jq -r '.[] | "=" * 80, "\(.name) \(.version) (\(.identifier))", "", .text, ""' web/dist/licenses.json
