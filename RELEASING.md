# Releasing ottla

A release is a pushed tag `vX.Y.Z`. [`release.yml`](.github/workflows/release.yml) builds and attests it;
a maintainer approves the job that publishes, then publishes the draft release.

| Job | Holds | Does |
|---|---|---|
| `binaries`, `chart` | nothing | build the archives, their SBOMs and the Helm chart |
| `image`, `index` | a token for GHCR | push the image by digest, then tag it `X.Y.Z` |
| `provenance` | an OIDC identity of its own | [slsa-framework/actions](https://github.com/slsa-framework/actions) signs a [SLSA Build Level 3](https://slsa.dev/spec/v1.0/levels) provenance over the archives, SBOMs, chart and image |
| `publish` | the `release` environment | drafts the GitHub release, pushes the chart, moves `latest` |

## One-time setup

- Settings → Environments → `release`, with a required reviewer. It needs no secrets.
- Settings → General → Releases → immutable releases.
- The GHCR packages `ottla` and `charts/ottla` are public; a new package starts private.

## Release

1. Set the version in `Cargo.toml`, `Cargo.lock` (`cargo check`) and `deploy/helm/ottla/Chart.yaml` (twice), and
   give `CHANGELOG.md` its section.
2. Rehearse: Actions → release → Run workflow. It builds and attests everything and publishes nothing.
3. `git tag -a vX.Y.Z -m X.Y.Z && git push origin vX.Y.Z`
4. Approve `publish`. Read the draft release, then publish it.
5. Set the version in the README's install commands.

## Verifying a release

With [slsa-verifier](https://github.com/slsa-framework/verifier) (not the archived project of the same name):

```sh
slsa-verifier build ottla-X.Y.Z.intoto.jsonl ottla-X.Y.Z-x86_64-unknown-linux-gnu.tar.gz \
  --param expected_source:github.com/ottla-project/ottla \
  --param 'trusted_builders:[https://github.com/ottla-project/ottla/.github/workflows/release.yml@refs/tags/vX.Y.Z]' \
  --signer 'sigstore::https://token.actions.githubusercontent.com::https://github.com/slsa-framework/actions/.github/workflows/attest_actions.yml@SHA' \
  --require-signatures --level 3
```

`SHA` is the commit that `release.yml` at that tag pins `attest_actions.yml` to. For a rehearsal, the builder ends in
`@refs/heads/main`.

For the image, give `--subject sha256:<digest>` instead of a file; the digest is what
`docker buildx imagetools inspect ghcr.io/ottla-project/ottla:X.Y.Z` prints.

## SBOMs and licences

- Each archive has a CycloneDX SBOM beside it, `ottla-X.Y.Z-<target>.cdx.json`: the crates in the binary and the
  packages in the frontend bundle.
- The image carries an SPDX SBOM: `docker buildx imagetools inspect <image> --format '{{ json .SBOM }}'`. It lists
  the crates and the base image's packages, not the frontend's.
- `THIRD_PARTY_LICENSES` is in the archives, and in the image under `/usr/share/doc/ottla`.
