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
                  k6
                  docker-client
                  postgresql_18
                ];

                languages.javascript = {
                  enable = true;
                  package = pkgs.nodejs_22;
                  npm.enable = true;
                };

                processes.app.exec = "npm run dev -- --ignore-lock";
                # Lead is not packaged in nixpkgs. The official pinned image
                # supplies TIN-compatible BM25; Dockerfile adds pgvector.
                processes.postgres.exec = ''
                  docker run --rm --name mnemosyne-postgres \
                    -p 127.0.0.1:5433:5432 \
                    -e POSTGRES_USER=mnemosyne -e POSTGRES_PASSWORD=local-development \
                    -e POSTGRES_DB=mnemosyne \
                    -v mnemosyne-postgres-data:/var/lib/postgresql \
                    mnemosyne-postgres:local
                '';
                env.DATABASE_URL = "postgres://mnemosyne:local-development@127.0.0.1:5433/mnemosyne";

                scripts.app-setup = {
                  description = "Install dependencies and create missing development secrets template";
                  exec = ''
                    set -eu
                    cd ${pkgs.lib.escapeShellArg config.devenv.root}
                    npm ci
                    docker build -t mnemosyne-postgres:local postgres
                    if [ ! -e .dev.vars.postgres ]; then
                      (umask 077; cp -n .dev.vars.example .dev.vars.postgres)
                    fi
                    echo "Set API_TOKEN in .dev.vars.postgres, then start devenv-flake-up and run npm run db:migrate; see README.md."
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
                  echo "devenv-flake-up: start Postgres and Astro at http://127.0.0.1:8787."
                  echo "app-check: formatting, lint, types, unit tests, and build checks."
                  echo "Postgres (Lead + pgvector), R2 and Durable Objects are local; Workers AI uses your Cloudflare account."
                  echo "Start Docker before devenv-flake-up. Run npm run db:migrate once Postgres is ready."
                  echo "Cloudflare login, resource creation, and migrations are manual; see README.md."
                '';
              })
            ];
          };
        });
    };
}
