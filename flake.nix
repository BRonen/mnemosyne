{
  inputs = {
    nixpkgs.url = "github:cachix/devenv-nixpkgs/rolling";
    systems.url = "github:nix-systems/default";
    devenv.url = "github:cachix/devenv";
    devenv.inputs.nixpkgs.follows = "nixpkgs";
  };

  nixConfig = {
    extra-trusted-public-keys = "devenv.cachix.org-1:w1cLUi8dv3hnoSPGAuibQv+f9TZLr6cv/Hm9XgU50cw=";
    extra-substituters = "https://devenv.cachix.org";
  };

  outputs = { self, nixpkgs, devenv, systems, ... } @ inputs:
    let
      forEachSystem = nixpkgs.lib.genAttrs (import systems);
    in
    {
      packages = forEachSystem (system: {
        devenv-up = self.devShells.${system}.default.config.procfileScript;
      });

      devShells = forEachSystem (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          default = devenv.lib.mkShell {
            inherit inputs pkgs;
            modules = [
              ({ pkgs, config, ... }: {
                packages = with pkgs; [
                  git
                  curl
                  jq
                ];

                languages.javascript = {
                  enable = true;
                  package = pkgs.nodejs_22;
                  npm.enable = true;
                };

                processes.app.exec = "npm run dev -- --ignore-lock";

                scripts.app-setup = {
                  description = "Install dependencies and create missing development secrets template";
                  exec = ''
                    set -eu
                    cd ${pkgs.lib.escapeShellArg config.devenv.root}
                    npm ci
                    if [ ! -e .dev.vars.development ]; then
                      (umask 077; cp -n .dev.vars.example .dev.vars.development)
                    fi
                    echo "Set API_TOKEN in .dev.vars.development and configure the remote development bindings; see README.md."
                  '';
                };

                scripts.app-check = {
                  description = "Check formatting, lint, types, unit tests, and the Worker build";
                  exec = ''
                    set -eu
                    cd ${pkgs.lib.escapeShellArg config.devenv.root}
                    npm run format:check
                    npm run lint
                    npm run typecheck
                    npm test
                    npm run build:check
                  '';
                };

                enterShell = ''
                  echo "Mnemosyne — Node $(node --version), npm $(npm --version)"
                  echo "app-setup: install dependencies and create the development secrets template if missing."
                  echo "devenv up: start Astro at http://127.0.0.1:8787."
                  echo "app-check: formatting, lint, types, unit tests, and build checks."
                  echo "AI, Vectorize, R2, and D1 use remote development bindings; Durable Object state is local."
                  echo "Cloudflare login, resource creation, and migrations are manual; see README.md."
                '';
              })
            ];
          };
        });
    };
}
