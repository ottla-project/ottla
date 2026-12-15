#!/bin/sh
# Prints a CycloneDX SBOM of a binary built with cargo auditable: sbom.sh <binary> <version>
# The crates come from the binary, the frontend packages from web/dist. Needs syft and jq.
set -eu
web="$(dirname "$0")/../web/dist/licenses.json"
syft scan "file:$1" --source-name ottla --source-version "$2" -o cyclonedx-json |
  jq --slurpfile web "$web" '
    if ([.components[] | select(.purl // "" | startswith("pkg:cargo/"))] | length) == 0
    then error("no crates in the binary: build it with cargo auditable") else . end
    | .components += [$web[0][] | {
        type: "library", name, version,
        purl: "pkg:npm/\(.name | sub("^@"; "%40"))@\(.version)",
        "bom-ref": "pkg:npm/\(.name | sub("^@"; "%40"))@\(.version)",
        licenses: [{ license: { name: .identifier } }]
      }]'
