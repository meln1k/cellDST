#!/usr/bin/env bash
# Build the patched rusty_v8 from source, upload it to a GitHub release named
# after its recipe, and point nix/rusty-v8/prebuilt.json at it. Run it after
# changing nix/rusty-v8/ or the `nixpkgs-v8` pin, then commit prebuilt.json.
#
# Needs Nix and gh, signed in with write access to the repository. A cold
# build takes 11 minutes on 16 cores.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
repo=meln1k/cellDST

nix build -L --no-link '.#rusty-v8-source^out,binding'
archive=$(nix eval --raw '.#rusty-v8-source.outPath')
binding=$(nix eval --raw '.#rusty-v8-source.binding.outPath')
version=$(nix eval --raw '.#rusty-v8-source.version')
recipe=$(basename "$archive" | cut -c1-32)
tag="rusty-v8-$version-$recipe"

assets=$(mktemp -d)
trap 'rm -rf "$assets"' EXIT
cp "$archive" "$assets/librusty_v8.a"
cp "$binding" "$assets/src_binding.rs"

if gh release view "$tag" -R "$repo" >/dev/null 2>&1; then
  echo "$tag is already published; checking that it holds this build" >&2
  mkdir "$assets/published"
  gh release download "$tag" -R "$repo" -D "$assets/published"
  cmp "$assets/librusty_v8.a" "$assets/published/librusty_v8.a"
  cmp "$assets/src_binding.rs" "$assets/published/src_binding.rs"
else
  # --latest=false: celld's own releases stay the repository's latest.
  gh release create "$tag" -R "$repo" --latest=false \
    --title "rusty_v8 $version with workerd's promise context patches" \
    --notes "Built by nix/rusty-v8 (recipe $recipe). Fetched by \`.#rusty-v8\`; see nix/README.md." \
    "$assets/librusty_v8.a" "$assets/src_binding.rs"
fi

cat > nix/rusty-v8/prebuilt.json <<EOF
{
  "tag": "$tag",
  "archive": "$(nix hash file --type sha256 --sri "$assets/librusty_v8.a")",
  "binding": "$(nix hash file --type sha256 --sri "$assets/src_binding.rs")"
}
EOF
nix build --no-link '.#rusty-v8^out,binding'
echo "published $tag; commit nix/rusty-v8/prebuilt.json" >&2
