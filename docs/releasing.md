# Cutting a release

A runbook (DOC-6). Everything below is `make` or `git`; the workflow calls
the same targets, so a release can be reproduced locally.

## Before the tag

1. **Decide the number.** SemVer (VER-2). Pre-1.0, so a minor bump may break;
   after 1.0.0, only a major may. Classify every contract change in the
   release against VER-3's table first — a Semantic change (same wire format,
   different meaning) counts as breaking even when nothing fails to compile.

2. **Set it in the source.** `SemVer` in `internal/domain/version.go`. This is
   the fact; the tag is the assertion, and `make release-check` refuses to
   build artifacts when they disagree.

3. **Write the changelog section.** Rename `## [Unreleased]` to
   `## [X.Y.Z] - YYYY-MM-DD` and add the comparison links at the bottom. The
   release notes are extracted from this section, so an empty one fails the
   publish job rather than shipping a release with no notes.

4. **Check the gates locally**, which is cheaper than finding out in CI:

   ```sh
   make ci-build          # build, vet, tests, golden, CLI surface
   make dist              # the artifacts themselves
   govulncheck ./...      # must be zero reachable (SEC-9)
   ```

## The tag

Annotated and signed — VER-12, and the release workflow refuses anything
else:

```sh
git tag -s vX.Y.Z -m "stellar-ingest vX.Y.Z"
git tag -v vX.Y.Z          # must print a Good signature
git push origin vX.Y.Z
```

Signing uses SSH, configured per-repo:

```sh
git config --local gpg.format ssh
git config --local user.signingkey ~/.ssh/id_ed25519.pub
git config --local tag.gpgsign true
git config --local gpg.ssh.allowedSignersFile ~/.config/git/allowed_signers
```

For GitHub to show the tag as **Verified** rather than merely signed, the
same public key must be registered at github.com/settings/keys as a
**Signing Key** — a separate entry from the authentication key. Without it
the release still builds; the workflow warns.

## What the tag triggers

`.github/workflows/release.yml`:

| Job | Does |
| --- | --- |
| `verify` | Tag is annotated and signed (checked via the API, not git — see below); `SemVer` matches the tag |
| `binaries` | `make dist`, CycloneDX SBOM, SLSA provenance via Sigstore |
| `image` | Builds and pushes `ghcr.io/withobsrvr/stellar-ingest`, attests the digest |
| `publish` | GitHub Release with the tarball, SBOM, `SHA256SUMS` and the changelog section |

## Verifying a release

What a consumer runs, and therefore what to check once before announcing:

```sh
gh attestation verify stellar-ingest_X.Y.Z_linux_amd64.tar.gz -R withObsrvr/stellar-ingest
sha256sum -c SHA256SUMS
```

## Rehearsing without releasing

The workflow takes `workflow_dispatch` with `dry_run` (default true):
everything builds, the SBOM and attestations are produced, nothing is
published.

```sh
gh workflow run release.yml -f dry_run=true
```

### Why the tag check uses the API

`actions/checkout` fetches a tag push as `+<sha>:refs/tags/<name>`, which
recreates the tag **locally** as a lightweight ref pointing straight at the
commit. The annotation object — and with it the signature — is never
fetched, so `git cat-file -t vX.Y.Z` reports `commit` for a tag that is
annotated and signed on the remote. The first real release failed on exactly
that. The check asks the API what the tag actually is.

## When a new standard-library advisory lands

The `govulncheck` gate will go red on `main` without anyone changing code —
that is the gate working. The fix is a toolchain bump, in two places:

1. `toolchain goX.Y.Z` in `go.mod`. This is what CI, `make dist` and the
   release artifacts use, so it closes the advisory for everything shipped.
2. `nix flake update nixpkgs`, once nixpkgs carries that Go. Until then the
   flake build keeps using the older toolchain — nixpkgs sets
   `GOTOOLCHAIN=local`, so it ignores the directive — and CI warns about the
   mismatch rather than failing on it.

Both, or the divergence becomes permanent and silent.

## Why the release binary is built in a container, not by Nix

Two different jobs, and only one of them is Nix's.

**Nix is the reproducibility story.** `nix build` pins every input and gives
the same output from the same commit. It is what the dev shell and `nix
flake check` use, and it stays.

**It cannot be the distribution story.** A Nix-built binary hard-codes its
interpreter into the store:

```
$ patchelf --print-interpreter result/bin/stellar-ingest
/nix/store/pqyiidz5mi73wv5f91d48s9plcqyj5bz-glibc-2.44-57/lib/ld-linux-x86-64.so.2
```

On any machine without that exact store path it does not fail with "needs a
newer glibc" — it fails with *no such file or directory*, because the loader
named in the ELF header is not there. Static linking would fix it in
principle; with cgo and a bundled DuckDB it is not a flag change.

So the release binary is built inside `golang:1.26.11-bookworm`, pinned by
digest, which puts the glibc floor at **2.34**. Built on the runner instead,
as v0.1.1 was, the floor is whatever `ubuntu-latest` happens to be — 2.38 at
the time, which Debian 12 and Ubuntu 22.04 cannot run.

glibc is not the only floor. DuckDB is C++, so `libstdc++` matters too, and
it is the binding constraint on the RHEL family. Tested by running the
artifact:

| distribution | result |
| --- | --- |
| Debian 12 (bookworm) | ✅ |
| Debian 13 (trixie) | ✅ |
| Ubuntu 22.04 | ✅ |
| Ubuntu 24.04 | ✅ |
| Amazon Linux 2023 | ✅ |
| **RHEL 9 / Rocky 9 / Alma 9** | ❌ `GLIBCXX_3.4.30 not found` |

RHEL 9 ships GCC 11's `libstdc++` (GLIBCXX 3.4.29); bookworm's GCC 12 emits
3.4.30. Static-linking the C++ runtime is the usual answer and does not
work here — `-extldflags -static-libstdc++` and `CGO_LDFLAGS` are both
overridden by duckdb-go's own cgo directives, verified by `ldd` on the
result. Closing that means either building on a GCC 11 base or changing how
duckdb-go links, and is carried as a known gap rather than guessed at.

`make dist-portable` does it, `make dist-verify-portable` checks it by
running the artifact on the oldest base rather than by reading symbol
versions, and both are make targets so the pipeline is reproducible by hand.

## Known gaps

- **linux/amd64 only.** The binary is cgo and bundles DuckDB, so
  cross-compiling is not a flag change. An arm64 artifact needs a native
  runner in the matrix.
- **RHEL 9 and its rebuilds cannot run the tarball** — `libstdc++`, not
  glibc. See the table above. Those users can build from source or use the
  container image, whose runtime base is bookworm.
- **Docker Hub is not published to.** ghcr needs no stored credential; a
  mirror would need one (SEC-1 wants it scoped and rotatable).
- **SLSA Build Level.** The GitHub-native attestation puts this at L2.
  SEC-10 wants L3 for public releases, which needs a hardened, isolated
  builder.
