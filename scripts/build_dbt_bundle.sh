#!/usr/bin/env bash
# Makes build/dbt_bundle.zip: a movable Python 3.11, dbt-redshift, the dbt
# packages and this dbt project. The dbt build runs from it without internet.
# Needs Linux or WSL, zip and pip. The GitHub deploy workflow runs it for you.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/build/dbt"
export PATH="$HOME/.local/bin:$PATH" UV_PYTHON_INSTALL_DIR="$ROOT/build/uv-python"
command -v uv >/dev/null || { echo "Install uv first: python3 -m pip install uv"; exit 1; }

rm -rf "$OUT" "$ROOT/build/dbt_bundle.zip"
mkdir -p "$OUT/dbt_project"
uv python install --quiet --no-bin 3.11
PYTHON_BIN="$(readlink -f "$(uv python find --managed-python 3.11)")"
cp -r "$(dirname "$(dirname "$PYTHON_BIN")")" "$OUT/python"
rm -f "$OUT/python/lib/python3.11/EXTERNALLY-MANAGED"
uv pip install --quiet --python "$OUT/python/bin/python3.11" -r "$ROOT/requirements-dbt.txt"

cd "$ROOT/dbt_project"
cp -r dbt_project.yml packages.yml package-lock.yml profiles.yml models tests seeds "$OUT/dbt_project/"
cd "$OUT/dbt_project"
"$OUT/python/bin/python3.11" -m dbt.cli.main deps
test -d dbt_packages/dbt_utils
rm -rf logs target "$OUT/python/share" "$OUT/python/include"
find "$OUT/python" -type d -name __pycache__ -prune -exec rm -rf {} +
find "$OUT/python" -name '*.a' -delete

cd "$OUT"
zip -qr ../dbt_bundle.zip python dbt_project
cd "$ROOT"
rm -rf "$OUT" "$ROOT/build/uv-python"
ls -lh "$ROOT/build/dbt_bundle.zip"
