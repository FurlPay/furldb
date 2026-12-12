# Whitepaper

| File | Role |
|---|---|
| `furldb-whitepaper.tex` | **Canonical source.** LaTeX, A4, 11pt. |
| `furldb-whitepaper.pdf` | Rendered PDF, 17 pages. |
| `whitepaper-print.html` | Print-styled HTML used to produce the PDF in this environment. |
| `build.sh` | Rebuild the PDF. |

## Rebuilding from the LaTeX source

Any TeX Live installation, or a single `tectonic` binary:

```bash
tectonic --outdir . furldb-whitepaper.tex
# or
pdflatex furldb-whitepaper.tex && pdflatex furldb-whitepaper.tex
```

Run `pdflatex` twice so the table and section cross-references resolve.

Dependencies are deliberately limited to packages present in every TeX Live
installation: `lmodern`, `geometry`, `amsmath`, `amssymb`, `booktabs`, `array`,
`xcolor`, `listings`, `caption`, `enumitem`, `microtype`, `hyperref`.

## Why the PDF was not produced by LaTeX here

The machine this was authored on has **no TeX distribution installed**, and
`tectonic`'s package bundle host (`relay.fullyjustified.net`) is unreachable
through this environment's HTTP proxy — it returns `502 Bad Gateway`, so
`tectonic` cannot fetch the bundle on first run.

Rather than ship no PDF, `furldb-whitepaper.pdf` was rendered from
`whitepaper-print.html` by headless Edge:

```bash
msedge --headless=new --disable-gpu --no-pdf-header-footer \
  --print-to-pdf=furldb-whitepaper.pdf whitepaper-print.html
```

**Consequence, stated plainly:** the PDF and the `.tex` carry the same content
and the same section structure, but not identical micro-typography. The PDF's
line breaking, hyphenation and float placement come from a browser print engine,
not from TeX. The `.tex` is authoritative; the PDF is a faithful rendering of the
same text.

If you have TeX available, prefer rebuilding from `furldb-whitepaper.tex` and
replacing the PDF.

## Verifying the committed PDF

```bash
# 17 pages, A4 (595 x 842 pt)
python -c "
import re
d = open('furldb-whitepaper.pdf','rb').read()
print('pages:', len(re.findall(rb'/Type\s*/Page[^s]', d)))
print('mediabox:', set(re.findall(rb'/MediaBox\s*\[([^\]]*)\]', d)))
"
```
