#!/usr/bin/env bash
# Build the FurlDB whitepaper.
#
# Prefers a real LaTeX engine. Falls back to the print-HTML rendering path,
# which is what produced the committed PDF (see README.md for why).
set -euo pipefail
cd "$(dirname "$0")"

if command -v tectonic >/dev/null 2>&1; then
  echo "==> building with tectonic"
  tectonic --outdir . furldb-whitepaper.tex
elif command -v pdflatex >/dev/null 2>&1; then
  echo "==> building with pdflatex (two passes for cross-references)"
  pdflatex -interaction=nonstopmode furldb-whitepaper.tex >/dev/null
  pdflatex -interaction=nonstopmode furldb-whitepaper.tex
else
  echo "==> no LaTeX engine found; falling back to headless-browser print"
  MSEDGE=""
  for c in \
    "/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe" \
    "/c/Program Files/Google/Chrome/Application/chrome.exe" \
    "$(command -v google-chrome || true)" \
    "$(command -v chromium || true)"
  do
    [ -n "$c" ] && [ -x "$c" ] && MSEDGE="$c" && break
  done
  if [ -z "$MSEDGE" ]; then
    echo "error: no LaTeX engine and no Chromium-based browser found." >&2
    echo "Install TeX Live or tectonic, then re-run." >&2
    exit 1
  fi
  HTML_URL=$(python3 -c "import pathlib; print(pathlib.Path('whitepaper-print.html').resolve().as_uri())")
  OUT_PDF=$(python3 -c "import pathlib; print(pathlib.Path('furldb-whitepaper.pdf').resolve())")
  TMPDIR=$(mktemp -d)
  "$MSEDGE" --headless=new --disable-gpu --no-pdf-header-footer \
    --user-data-dir="$TMPDIR" \
    --print-to-pdf="$OUT_PDF" \
    "$HTML_URL"
fi

echo "==> wrote furldb-whitepaper.pdf"
ls -l furldb-whitepaper.pdf
