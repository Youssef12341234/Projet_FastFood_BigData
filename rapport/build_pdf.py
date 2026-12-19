"""Assemble rapport/partie1.md à partie6.md en un PDF A4 (rapport/Rapport_FastFood_BigData.pdf).

Prérequis : pip install markdown ; Google Chrome installé.
    python rapport/build_pdf.py
Les noms du binôme se règlent dans la variable BINOME ci-dessous.
"""

import re
import subprocess
import sys
import tempfile
from pathlib import Path

import markdown

BINOME = "Binôme : à compléter"
ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "Rapport_FastFood_BigData.pdf"
CHROME_CANDIDATES = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "google-chrome",
    "chromium",
]

CSS = """
@page { size: A4; margin: 13mm 14mm 14mm 14mm; }
body { font-family: -apple-system, "Helvetica Neue", Arial, sans-serif; font-size: 9.3pt; line-height: 1.38; color: #1d1d1f; }
header { border-bottom: 2px solid #1a4f8b; padding-bottom: 6px; margin-bottom: 10px; }
header h1 { font-size: 17pt; margin: 0 0 2px; color: #1a4f8b; }
header p { margin: 1px 0; color: #444; }
h1 { font-size: 13.5pt; color: #1a4f8b; margin: 14px 0 5px; border-bottom: 1px solid #c9d6e6; padding-bottom: 2px; }
h2 { font-size: 11pt; margin: 10px 0 4px; color: #23364d; }
h3 { font-size: 10pt; margin: 8px 0 3px; color: #23364d; }
p, li { margin: 3px 0; text-align: justify; }
ul, ol { margin: 3px 0 3px 18px; padding: 0; }
table { border-collapse: collapse; margin: 5px 0 7px; font-size: 8.4pt; page-break-inside: avoid; }
th, td { border: 1px solid #c8ccd2; padding: 2px 6px; }
th { background: #eef3f9; }
code { font-family: Menlo, Consolas, monospace; font-size: 8.2pt; background: #f2f3f5; padding: 0 2px; border-radius: 2px; }
pre { background: #f4f5f7; border: 1px solid #e0e2e6; padding: 5px 7px; font-size: 7.6pt; line-height: 1.3; white-space: pre-wrap; word-break: break-all; page-break-inside: avoid; margin: 4px 0 6px; }
pre code { background: none; padding: 0; font-size: inherit; }
blockquote { margin: 5px 0; padding: 3px 9px; border-left: 3px solid #c9d6e6; color: #333; }
a { color: #1d1d1f; text-decoration: none; }
.part { page-break-before: auto; }
h1, h2, h3 { page-break-after: avoid; break-after: avoid; }
"""


def chrome_binary() -> str:
    for candidate in CHROME_CANDIDATES:
        if Path(candidate).exists() or subprocess.run(["which", candidate], capture_output=True).returncode == 0:
            return candidate
    sys.exit("Chrome/Chromium introuvable.")


def part_html(path: Path) -> str:
    text = path.read_text(encoding="utf-8")
    # Les liens vers captures/ deviennent du texte (nom de fichier) dans le PDF.
    text = re.sub(r"\[([^\]]+)\]\((?:\.\./)?captures/([^)]+)\)", r"\1 (`captures/\2`)", text)
    text = re.sub(r"\[([^\]]+)\]\(([^)]+\.md)\)", r"\1", text)
    return markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists"])


def main() -> None:
    parts = [ROOT / f"partie{number}.md" for number in range(1, 7)]
    body = "\n".join(f'<section class="part">{part_html(path)}</section>' for path in parts)
    page = f"""<!doctype html><html lang="fr"><head><meta charset="utf-8"><style>{CSS}</style></head><body>
<header>
<h1>Pipeline temps réel avec Spark et Kafka : analyse des commandes FastFood.ma</h1>
<p><b>Projet Écosystème Big Data 2</b> — 5<sup>e</sup> année EMSI — année universitaire 2026-2027</p>
<p>{BINOME}</p>
<p>Code, notebooks, scripts et captures : dépôt Git du projet (README.md pour le lancement, dossier <code>captures/</code>, journaux dans <code>data/logs/</code>).</p>
</header>
{body}
</body></html>"""
    with tempfile.NamedTemporaryFile("w", suffix=".html", delete=False, encoding="utf-8") as handle:
        handle.write(page)
    subprocess.run(
        [chrome_binary(), "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
         f"--print-to-pdf={OUTPUT}", f"file://{handle.name}"],
        check=True, capture_output=True,
    )
    print(OUTPUT)


if __name__ == "__main__":
    main()
