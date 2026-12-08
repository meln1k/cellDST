# rusty_v8's static library, built from source with workerd's promise context
# patches in its V8 and bindings for them in rusty_v8's C++ layer.
#
# Adapted from nixpkgs' pkgs/by-name/de/deno/rusty-v8/default.nix (150.4.0):
# the build runs in the Nix sandbox with nixpkgs' clang, gn, ninja and rustc,
# and downloads nothing. The source is rusty_v8's tag with its submodules: the
# crate on crates.io leaves out files the V8 build needs (ICU's data file,
# v8/tools) to stay under the registry's size limit.
#
# Output: `out` is librusty_v8.a, `binding` its src_binding.rs. celld links
# it through RUSTY_V8_ARCHIVE and RUSTY_V8_SRC_BINDING_PATH.
{
  lib,
  stdenv,
  fetchFromGitHub,
  rustPlatform,
  rustc,
  rust-bindgen,
  rustfmt,
  cargo,
  llvmPackages,
  pkg-config,
  glib,
  icu,
  libffi,
  python3,
  gn,
  ninja,
  symlinkJoin,
}:
let
  version = "158.0.0";

  rustToolchain = symlinkJoin {
    name = "rusty-v8-rust-toolchain";
    paths = [
      rustc
      rust-bindgen
      rustfmt
      cargo
      llvmPackages.libclang.lib
    ];
  };

  clangBasePath = symlinkJoin {
    name = "rusty-v8-llvm-toolchain";
    paths = [
      llvmPackages.clang-unwrapped.lib
      llvmPackages.clang
      llvmPackages.llvm
      llvmPackages.lld
    ];
    postBuild = ''
      dir="$out/lib/clang/${lib.versions.major llvmPackages.clang.version}/lib/${stdenv.hostPlatform.config}/"
      mkdir -p "$dir"
      ln -s ${llvmPackages.compiler-rt}/lib/linux/libclang_rt.builtins-* "$dir/libclang_rt.builtins${stdenv.hostPlatform.extensions.staticLibrary}"
    '';
  };
in
rustPlatform.buildRustPackage {
  pname = "rusty-v8-promise-context";
  inherit version;

  src = fetchFromGitHub {
    owner = "denoland";
    repo = "rusty_v8";
    tag = "v${version}";
    fetchSubmodules = true;
    hash = "sha256-h+/FA+z/V83CGcBL0HQnEoIkuCYlrgfhjIyS4rIVMio=";
  };

  patches = [
    # workerd's patches/v8/2023-06-22-Implement-Promise-Context-Tagging.patch
    # and 2026-06-05-Implement-cross-request-context-promise-resolve-handling.patch,
    # applied to V8 15.8.62.23 with fuzz and re-diffed, so this applies cleanly.
    ./v8-promise-context.patch
    # C++ shims and Rust wrappers for the API those patches add.
    ./promise-context-bindings.patch
  ];

  cargoHash = "sha256-iADkX/Ot9LmMstOeLy+I20MnFw+QGIq9PydHSmiqWmE=";

  nativeBuildInputs = [
    llvmPackages.clang
    python3
    pkg-config
    llvmPackages.lld
  ];
  buildInputs = [
    glib
    icu
    libffi
  ];

  # rusty_v8's build.rs downloads a Rust toolchain, the libclang package V8's
  # metagen step parses headers with, and a Debian sysroot. Nixpkgs provides
  # all three. The other edits drop compiler flags newer than nixpkgs' clang
  # and GN outputs nixpkgs' gn does not accept, as nixpkgs' rusty-v8 does.
  postPatch = ''
    substituteInPlace build.rs \
      --replace-fail '  download_rust_toolchain();' "" \
      --replace-fail '  download_gcs_dep("third_party/llvm-libclang");' "" \
      --replace-fail 'fn maybe_install_sysroot(arch: &str) {' \
        'fn maybe_install_sysroot(_arch: &str) {} fn _unused_sysroot(arch: &str) {'
    ln -sv ${rustToolchain} third_party/rust-toolchain

    substituteInPlace build/config/compiler/BUILD.gn \
      --replace-fail 'cflags += [ "-fdiagnostics-show-inlining-chain" ]' "" \
      --replace-fail 'cflags += [ "-fno-lifetime-dse" ]' "" \
      --replace-fail 'cflags = [ "-Wno-unsafe-buffer-usage-in-static-sized-array" ]' ""
    sed -i '/c_additional_outputs =$/{N;/\.dwo" \]/d}' build/config/compiler/BUILD.gn
    if grep -q '\.dwo" \]' build/config/compiler/BUILD.gn; then exit 1; fi
    substituteInPlace build/config/sanitizers/sanitizers.gni \
      --replace-fail '"-fsanitize-ignore-for-ubsan-feature=''${invoker.sanitizer}",' ""
    substituteInPlace build/toolchain/gcc_toolchain.gni \
      --replace-quiet 'inputs = rustc_wrapper_inputs' ""
  '';

  env = {
    V8_FROM_SOURCE = 1;
    PYTHON = "python3";
    NINJA = lib.getExe ninja;
    GN = lib.getExe gn;
    RUSTC_BOOTSTRAP = 1;
    EXTRA_GN_ARGS = lib.concatStringsSep " " [
      "use_system_libffi=true"
      "use_sysroot=false"
      "clang_version=\"${lib.versions.major llvmPackages.clang.version}\""
      "rustc_version=\"${rustc.version}\""
      "rust_sysroot_absolute=\"${rustToolchain}\""
      "rust_bindgen_root=\"${rustToolchain}\""
      # nixpkgs' libstd links against these, which Chromium's toolchain
      # does not yet need.
      "added_rust_stdlib_libs=[\"addr2line\",\"adler2\",\"gimli\",\"miniz_oxide\"]"
      # Metagen parses V8's object headers with libclang.
      "v8_metagen_libclang_so=\"${lib.getLib llvmPackages.libclang}/lib/libclang.so\""
      "v8_metagen_libclang_bindings_dir=\"${llvmPackages.libclang.src}/clang/bindings/python\""
    ];
    LIBCLANG_PATH = lib.makeLibraryPath [ llvmPackages.libclang ];
    CLANG_BASE_PATH = clangBasePath;
  };

  buildFeatures = [ "simdutf" ];

  hardeningDisable = [
    "libcxxhardeningfast"
    "fortify3"
  ];

  doCheck = false;

  outputs = [
    "out"
    "binding"
  ];

  installPhase = ''
    runHook preInstall
    cp target/*/release/gn_out/obj/librusty_v8${stdenv.hostPlatform.extensions.staticLibrary} $out
    cp target/*/release/gn_out/src_binding.rs $binding
    runHook postInstall
  '';

  requiredSystemFeatures = [ "big-parallel" ];

  meta = {
    description = "rusty_v8 ${version} with workerd's promise context patches";
    homepage = "https://github.com/denoland/rusty_v8";
    license = lib.licenses.mit;
    platforms = lib.platforms.linux;
  };
}
