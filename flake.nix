{
  description = "axo: a headless coding-agent core";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay";
    inputs.nixpkgs.follows = "nixpkgs";
  };
  outputs = { self, nixpkgs, rust-overlay }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAll (pkgs: let
        # Nightly enables parallel type checking within each large crate (-Zthreads).
        rust = (rust-overlay.lib.mkRustBin { } pkgs).nightly."2026-12-18".minimal.override {
          extensions = [ "clippy" "rustfmt" "rust-src" "rust-analyzer" ];
        };
        # Workspace crates compile incrementally; every other crate goes through sccache.
        # sccache cannot cache an incremental crate and refuses to start while
        # CARGO_INCREMENTAL is set, so those calls go straight to rustc. The file is named
        # `sccache` because the `cc` crate caches C objects only through a wrapper of that name.
        rustcWrapper = pkgs.writeShellScriptBin "sccache" ''
          for arg; do
            case $arg in incremental=* | -Cincremental=*) exec "$@" ;; esac
          done
          unset CARGO_INCREMENTAL
          exec ${pkgs.sccache}/bin/sccache "$@"
        '';
      in {
        default = pkgs.mkShell {
          nativeBuildInputs = [ pkgs.pkg-config ];
          buildInputs = [ pkgs.aws-lc pkgs.sqlite pkgs.zstd ];
          # Extras uses SQLite and Zstd. Outside this shell Cargo keeps its bundled builds.
          LIBSQLITE3_SYS_USE_PKG_CONFIG = "1";
          ZSTD_SYS_USE_PKG_CONFIG = "1";
          packages = with pkgs; [
            bun
            rust
            cargo-nextest
            clang
            mold
            sccache
          ];
          RUST_SRC_PATH = "${rust}/lib/rustlib/src/rust/library";
          shellHook = ''
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="clang"
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=mold -Zthreads=6"
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="clang"
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=mold -Zthreads=6"
            export RUSTC_WRAPPER="${rustcWrapper}/bin/sccache"
            export CARGO_INCREMENTAL=1
          '';
        };
      });
    };
}
