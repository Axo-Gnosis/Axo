#!/usr/bin/env fish
# Moves the helper to pi's latest main and the model catalog pi.dev generated from it, then
# rebuilds the bundle. Review pi's changelog and run the checks in ../README.md before committing.

cd (status dirname); or exit 1
nix flake update; or exit 1

set -l revision (curl -fsSI 'https://pi.dev/api/models?types=chat,image,classifier' \
    | string match -rgi '^x-pi-model-catalog-revision:\s*(sha256-[0-9a-f]{64})')
if test -z "$revision"
    echo "pi.dev sent no catalog revision" >&2
    exit 1
end
printf '{\n  "revision": "%s"\n}\n' $revision >model-catalog.json

bun run build.ts
