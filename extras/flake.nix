{
  description = "Axo-Extras: optional capabilities for axo hosts (subscription providers, local models, predictive text)";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAll (pkgs: let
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
          packages = with pkgs; [
            bun
            cargo
            cargo-nextest
            clang
            clippy
            mold
            rust-analyzer
            rustc
            rustfmt
            sccache
          ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          shellHook = ''
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="clang"
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=mold"
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="clang"
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-fuse-ld=mold"
            export RUSTC_WRAPPER="${rustcWrapper}/bin/sccache"
            export CARGO_INCREMENTAL=1
          '';
        };
      });
    };
}
