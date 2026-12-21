{
  # The pi the helper bundle is built from: a commit of pi's main (flake.lock) and the model catalog
  # pi.dev generated from main (model-catalog.json). `update.fish` moves both to the latest.
  description = "axo-pi helper: pi's runtime packages at a pinned commit";
  inputs.pi.url = "github:earendil-works/pi";
  # pi's Intel-macOS nixpkgs; this flake builds only for pi's other systems.
  inputs.pi.inputs.nixpkgs-darwin-x64.follows = "pi/nixpkgs";
  outputs = { self, pi }: {
    packages = builtins.mapAttrs (system: packages:
      let
        pkgs = pi.inputs.nixpkgs.legacyPackages.${system};
        revision = (builtins.fromJSON (builtins.readFile ./model-catalog.json)).revision;
        # pi's own package, built from source. It bakes in the catalog of pi's last release; a commit
        # needs the one generated from main, so its single `fetchurl` (the catalog) gets ours.
        built = packages.pi.override {
          fetchurl = args:
            assert args.name == "pi-model-catalog.json";
            pkgs.fetchurl {
              inherit (args) name;
              url = "https://pi.dev/api/models/revisions/${revision}?types=chat,image,classifier";
              sha256 = pkgs.lib.removePrefix "sha256-" revision;
            };
        };
      in {
        # `node_modules` beside this file links here: every pi package and its dependencies, as pi
        # installs them.
        default = pkgs.runCommand "axo-pi-node-modules" { } ''
          ln -s ${built}/lib/pi/node_modules $out
        '';
      }) pi.packages;
  };
}
