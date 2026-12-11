# Building with Nix

celld links a rusty_v8 158 whose V8 carries workerd's promise context
patches. A stock rusty_v8 archive cannot link celld: it lacks the
symbols `crates/celld/js/instances.rs` calls.

```sh
nix build .#celld            # the binary, in ./result/bin/celld
nix build .#image            # the container image: docker load < result
nix develop                  # cargo, clippy, rustfmt, esbuild, sqlite3, and
                             # RUSTY_V8_ARCHIVE / RUSTY_V8_SRC_BINDING_PATH set
                             # to the patched archive, so plain cargo works
```

Outside the dev shell, point cargo at the archive:

```sh
nix build '.#rusty-v8^out,binding'      # ./result and ./result-binding
export RUSTY_V8_ARCHIVE=$PWD/result RUSTY_V8_SRC_BINDING_PATH=$PWD/result-binding
cargo build --release -p celld
```

The Dockerfile and the Release workflow build this way. V8 compiles
against nixpkgs' glibc headers, so cargo must link celld on glibc 2.39 or
later (Debian trixie, Ubuntu 24.04), and the binary needs it to run.
rusty_v8's published archives compile against Chromium's Debian bullseye
sysroot instead; nixpkgs' clang wrapper puts its own glibc headers ahead
of a sysroot, so doing that here needs an unwrapped toolchain.

## The archive

`nix/rusty-v8/default.nix` builds rusty_v8 158.0.0 (V8 15.8.62.23) from
source in the Nix sandbox with nixpkgs' clang, gn, ninja and rustc. It is
adapted from nixpkgs' `pkgs/by-name/de/deno/rusty-v8` and downloads
nothing. The flake builds it for x86_64-linux only. It applies two patches:

- `v8-promise-context.patch`: workerd's
  `2023-06-22-Implement-Promise-Context-Tagging.patch` and
  `2026-06-05-Implement-cross-request-context-promise-resolve-handling.patch`,
  applied to V8 15.8 with fuzz and re-diffed, so this one applies cleanly.
- `promise-context-bindings.patch`: C++ shims in rusty_v8's `binding.cc`
  for `SetPromiseCrossContextCallback`,
  `SetPromiseCrossContextResolveCallback` (whose `std::function` needs a
  shim) and `Isolate::PromiseContextScope`. celld declares them itself
  (`crates/celld/js/instances.rs`), so it builds on the crates.io `v8`
  crate and needs only the archive.

A cold build takes 11 minutes on 16 cores and 32 GB, and far longer on a
4-core hosted runner.

## The published archive

`.#rusty-v8` does not build V8. It fetches the archive and its binding
from a GitHub release of this repository, by the hashes in
`nix/rusty-v8/prebuilt.json` (`nix/rusty-v8/prebuilt.nix`).
`.#rusty-v8-source` is the build itself.

The release tag carries the hash of `.#rusty-v8-source`'s store path,
which changes with its recipe: `nix/rusty-v8/` or the `nixpkgs-v8` pin in
`flake.lock`. When the recipe changes, evaluating `.#rusty-v8` fails until
its archive is published. Publish it, then commit `prebuilt.json`:

```sh
nix/rusty-v8/publish.sh     # builds .#rusty-v8-source, uploads it to the
                            # release rusty-v8-<version>-<recipe hash>, and
                            # writes prebuilt.json
```

V8 has its own nixpkgs pin, `nixpkgs-v8`, so updating `nixpkgs` for the
rest of the build does not change the recipe. Move `nixpkgs-v8` only when
V8 moves.

The trade-off: a fetched archive is trusted because whoever ran
`publish.sh` built it from the recipe its tag names, not because Nix built
it. The build is reproducible, so anyone can check a release:
`nix build .#rusty-v8-source` gives the same bytes. A binary cache such as
Cachix would trust a signing key instead and need no `prebuilt.json`, at
the cost of a service to run.
