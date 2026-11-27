#!/bin/bash
# Run beside rdf-vjets-linker-update.tar.gz in a fresh extraction of the retry kit.
set -euo pipefail
site=${1:-lxplus}
case "$site" in lxplus|local) ;; *) echo "Expected site lxplus or local" >&2; exit 2;; esac
here=$(cd -- "$(dirname -- "$0")" && pwd)
delta=rdf-vjets-linker-update.tar.gz
keep="$HOME/rdf-vjets-site-20261127"
mkdir -p "$keep"
(cd "$here" && printf '%s  %s\n' 021d181b2762f4b8514f10f307ad30d510f6d5c94278df62874767477664c6cc "$delta" | sha256sum -c -)
oldtmp="/tmp/$(id -un)"
old="$oldtmp/scratch/rdf-vjets-lxplus"
if [[ "$site" == lxplus && -f "$oldtmp/lxplus-restoration-results.tar.gz" ]]; then
  if (cd "$oldtmp" && printf '%s  %s\n' 86645ce9313f929961d716f592760d360bcdb99e26381037bcf23662f580feaf lxplus-restoration-results.tar.gz | sha256sum -c --status); then
    cp -n "$oldtmp/lxplus-restoration-results.tar.gz" "$keep/lxplus999-first-preflight-failure.tar.gz"
  fi
fi
receipt="$keep/$site-linker-results.tar.gz"
if [[ -e "$receipt" ]]; then
  echo "Preserve the existing $receipt under another name before retrying." >&2
  exit 2
fi
scratch=$(mktemp -d "${TMPDIR:-/tmp}/rdf-vjets-linker.XXXXXXXX")
echo "Working directory $scratch"
if [[ -f "$old/campaign/manifest.json" ]]; then
  cp -a --reflink=auto "$old" "$scratch/rdf-vjets-lxplus"
elif [[ -f "$keep/rdf-vjets-lxplus-2022preEE.tar.gz" ]]; then
  (cd "$keep" && printf '%s  %s\n' 42800514e0307bbb1f10d1eb89d030e332a773c7f2c471dbfde4cad37414c32c rdf-vjets-lxplus-2022preEE.tar.gz | sha256sum -c -)
  tar -xzf "$keep/rdf-vjets-lxplus-2022preEE.tar.gz" -C "$scratch"
else
  echo "Missing $old and $keep/rdf-vjets-lxplus-2022preEE.tar.gz. Use the original node or copy back the original transfer archive." >&2
  exit 2
fi
tar -xzf "$here/$delta" -C "$scratch"
rc=0
env -i PATH=/usr/bin:/bin LANG=C HOME="$scratch" /usr/bin/python3 -I \
  "$scratch/rdf-vjets-lxplus/site_test.py" run --site "$site" --mode both \
  --expect 34fd11951947afc9582d99f12844230639a6ec703b3dc3d21ddeb4289dcafd89 \
  --work "$scratch/run" --results "$receipt" || rc=$?
if [[ -f "$receipt" ]]; then
  (cd "$keep" && sha256sum "$site-linker-results.tar.gz" | tee "$site-linker-results.tar.gz.sha256")
fi
exit "$rc"
