#!/usr/bin/env bash
# apps/swap/www/, the swap app's pages, as committed: the AMM pages built from
# skein-amm's page library (web/ui), then the 1Color pages (skein-1color's www/)
# copied into apps/swap/www/color/, then the API
# docs (api/openapi.json, api/index.html, api/llms.txt: the sources, kept outside www/ because the vite
# build empties it) copied into apps/swap/www/api/, with the agent skill (skills/open-exchange, its generated
# blocks first rewritten by scripts/skill-sync.js): SKILL.md as api/skill.md, its references/ and examples/
# under api/skill/ (scripts/skill-sync.js --check compares the copy with its sources: keep the two in step).
#
# On the `next` branch (skein next; plan-ox-port PX5, Q2: apps and pages by FOLDER, nothing tagged) the
# pages come from the sibling worktrees as they stand, no tag and no tarball:
#   scripts/www.sh                     AMM pages from $AMM_DIR (default ../wt-skein-amm-next) web/ui,
#                                      1Color pages from $COLOR_DIR (default ../wt-skein-mandala-next) www/
#   AMM_DIR=… COLOR_DIR=… scripts/www.sh
# The released way (a skein-amm checkout at the tag, the 1Color pages by tarball URL and sha256):
#   WWW_FROM=release [AMM_DIR=<a skein-amm checkout at the tag>] scripts/www.sh   (AMM_DIR default ../skein-amm)
#   scripts/www.sh api                 (the API docs and the skill only, either way)
# Needs Node 22+ and npm (skein-amm vendors runar-sdk since 0.38.0: no Rúnar checkout).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OX="$(pwd)"
AMM_TAG=v0.55.1
TAG=v0.14.0
WWW_FROM="${WWW_FROM:-worktrees}"
if [ "${1:-}" != api ] && [ "$WWW_FROM" = worktrees ]; then
AMM_DIR="${AMM_DIR:-$OX/../wt-skein-amm-next}"
COLOR_DIR="${COLOR_DIR:-$OX/../wt-skein-mandala-next}"
[ -f "$AMM_DIR/web/ui/package.json" ] || { echo "www.sh: $AMM_DIR has no web/ui (set AMM_DIR to the skein-amm next worktree)" >&2; exit 1; }
[ -f "$COLOR_DIR/www/tokens/index.html" ] || { echo "www.sh: $COLOR_DIR has no www/ (set COLOR_DIR to the skein-mandala next worktree, its pages built: cd web && npm run build)" >&2; exit 1; }
AMM_AT="$(git -C "$AMM_DIR" rev-parse --short HEAD)$(git -C "$AMM_DIR" diff --quiet HEAD -- web || echo +dirty)"
COLOR_AT="$(git -C "$COLOR_DIR" rev-parse --short HEAD)$(git -C "$COLOR_DIR" diff --quiet HEAD -- www || echo +dirty)"
(cd "$AMM_DIR/web/engine" && npm ci)
(cd "$AMM_DIR/web/ui" && npm ci && npx tsc -b && npx vite build --outDir "$OX/apps/swap/www" --emptyOutDir)
rm -rf apps/swap/www/color
mkdir -p apps/swap/www/color
cp -R "$COLOR_DIR/www/." apps/swap/www/color/
elif [ "${1:-}" != api ]; then
AMM_DIR="${AMM_DIR:-$OX/../skein-amm}"
want="$(git -C "$AMM_DIR" rev-parse "${AMM_TAG}^{commit}")"
have="$(git -C "$AMM_DIR" rev-parse HEAD)"
[ "$want" = "$have" ] || { echo "www.sh: $AMM_DIR is at $have, not skein-amm ${AMM_TAG} ($want): check the tag out there (a worktree)" >&2; exit 1; }
(cd "$AMM_DIR/web/engine" && npm ci)
(cd "$AMM_DIR/web/ui" && npm ci && npx tsc -b && npx vite build --outDir "$OX/apps/swap/www" --emptyOutDir)

URL="https://github.com/shruggr/skein-1color/archive/refs/tags/${TAG}.tar.gz"
SHA256=711cf14ce74851dd6cfd96d6be106caa4efe7c8a285e816134cda60497e7b8b1
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
curl -sSfL -o "$tmp/c.tar.gz" "$URL"
echo "${SHA256}  $tmp/c.tar.gz" | sha256sum -c --quiet -
tar -xzf "$tmp/c.tar.gz" -C "$tmp" "skein-1color-${TAG#v}/www"
rm -rf apps/swap/www/color
mkdir -p apps/swap/www/color
cp -R "$tmp/skein-1color-${TAG#v}/www/." apps/swap/www/color/
fi
node scripts/skill-sync.js
rm -rf apps/swap/www/api
mkdir -p apps/swap/www/api/skill
cp api/openapi.json api/index.html api/llms.txt apps/swap/www/api/
cp skills/open-exchange/SKILL.md apps/swap/www/api/skill.md
cp -R skills/open-exchange/references skills/open-exchange/examples apps/swap/www/api/skill/
if [ "${1:-}" = api ]; then echo "apps/swap/www/api/ <- api/ + skills/open-exchange"
elif [ "$WWW_FROM" = worktrees ]; then echo "apps/swap/www/ <- $AMM_DIR web/ui (${AMM_AT}) + $COLOR_DIR www/ (${COLOR_AT}) + api/ + skills/open-exchange"
else echo "apps/swap/www/ <- skein-amm ${AMM_TAG} web/ui + skein-1color ${TAG} www/ + api/ + skills/open-exchange"; fi
