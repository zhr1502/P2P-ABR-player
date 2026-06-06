{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, systems, nixpkgs }:
  let
    eachSystem = f: nixpkgs.lib.genAttrs (import systems) (
      system: f (
        let
          pkgs = import nixpkgs {
            inherit system;
            config.allowUnfree = true;
          };
        in pkgs
      )
    );
  in
  {
    devShells = eachSystem (pkgs: {
      default =
      pkgs.mkShell {
        buildInputs = with pkgs; [
          python3
          stdenv.cc.cc.lib
        ];

        shellHook = ''
          export LD_LIBRARY_PATH=${pkgs.lib.makeLibraryPath [
            pkgs.stdenv.cc.cc.lib
            pkgs.zlib
            pkgs.glib
          ]}

          if [ ! -d ".venv" ]; then
            echo "Creating virtual environment..."
            python -m venv .venv
          fi

          source .venv/bin/activate
          echo "Environment ready! You can now run: pip install torch torchvision torchaudio"
        '';
      };
    });
  };
}
