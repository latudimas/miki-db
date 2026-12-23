{
  description = "Miki DB — Pure-TypeScript browser-native SQL database with binary WAL and Effect-TS";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/c1c5a923f21feac2512e746e5435753aeba1893f";
  };

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "aarch64-darwin"
        "x86_64-linux"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f (import nixpkgs { inherit system; }));
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShellNoCC {
          packages = [
            pkgs.nodejs_26
            pkgs.pnpm_12
            pkgs.typescript_7
            pkgs.quint
          ];

          shellHook = ''
            export PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1
          '';
        };
      });
    };
}
