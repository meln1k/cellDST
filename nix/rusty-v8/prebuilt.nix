# The archive `source` builds, as nix/rusty-v8/publish.sh uploaded it to a
# GitHub release, fetched by its hash instead of built: V8 takes long to
# build. prebuilt.json names the release and the hashes.
#
# The release tag carries the hash of `source`'s store path, which changes
# with its recipe (nix/rusty-v8/ and the `nixpkgs-v8` pin). Evaluation fails
# when the recipe has changed and nobody has published its archive, so the
# archive fetched is always the one this recipe was built into.
{
  lib,
  fetchurl,
  runCommand,
  source,
}:
let
  prebuilt = lib.importJSON ./prebuilt.json;
  recipe = builtins.unsafeDiscardStringContext (
    builtins.substring 0 32 (baseNameOf source.outPath)
  );
  tag = "rusty-v8-${source.version}-${recipe}";
  fetch =
    file: hash:
    fetchurl {
      url = "https://github.com/meln1k/cellDST/releases/download/${prebuilt.tag}/${file}";
      inherit hash;
    };
in
assert lib.assertMsg (prebuilt.tag == tag) ''
  nix/rusty-v8 changed, and its archive is not published: prebuilt.json names
  ${prebuilt.tag}, the recipe is ${tag}. Run nix/rusty-v8/publish.sh, or build
  from source with .#rusty-v8-source.'';
runCommand "rusty-v8-promise-context-prebuilt-${source.version}"
  {
    outputs = [
      "out"
      "binding"
    ];
    inherit (source) meta;
  }
  ''
    ln -s ${fetch "librusty_v8.a" prebuilt.archive} $out
    ln -s ${fetch "src_binding.rs" prebuilt.binding} $binding
  ''
