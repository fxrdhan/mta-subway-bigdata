"""Lint repository README files offline. Never execute their examples."""
from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r"\]\(([^()\s]+)(?:\s+\"[^\"]*\")?\)")
HEADING = re.compile(r"^(#{1,6})\s+(.+)$")
FENCE = re.compile(r"^\s*([~]{3,}|[\x60]{3,})(\S*)\s*$")


def check(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or not lines[0].startswith("# "):
        yield 1, "Start with a level-one heading"
    fence = None
    for n, line in enumerate(lines, 1):
        match = FENCE.match(line)
        if fence:
            if line.strip() == fence:
                if language in ("bash", "sh"):
                    result = subprocess.run([language, "-n"], input="\n".join(code), text=True,
                                            capture_output=True)
                    if result.returncode:
                        yield start, f"Invalid {language} syntax in this block"
                fence = None
            else:
                code.append(line)
        elif match:
            fence, language = match.groups()
            start, code = n, []
        elif n > 1 and line.startswith("# "):
            yield n, "Use only one level-one heading"
        else:
            for link in LINK.findall(re.sub(r"\x60[^\x60]*\x60", "", line)):
                url = urlsplit(link)
                if url.scheme in ("http", "https", "mailto"):
                    continue
                target = (path.parent / unquote(url.path)).resolve() if url.path else path
                if url.scheme or url.netloc or not target.is_relative_to(ROOT) or not target.exists():
                    yield n, f"Invalid local link: {link}"
                elif url.fragment and target.is_file() and target.suffix == ".md":
                    headings = [h[2] for text in target.read_text().splitlines()
                                if (h := HEADING.match(text))]
                    anchors = {re.sub(r"[^\w -]", "", h.lower()).replace(" ", "-") for h in headings}
                    if unquote(url.fragment) not in anchors:
                        yield n, f"Missing heading: {link}"
    if fence:
        yield start, "Unclosed code block"


def main():
    files = []
    for directory, folders, names in ROOT.walk():
        folders[:] = [name for name in folders if name not in
                      {".git", ".venv", "node_modules", "dist", "__pycache__"}]
        files.extend(directory / name for name in names
                     if name in {"README.md", "README_Source_Code.md"})
    if ROOT / "README.md" not in files:
        raise SystemExit("Missing root README.md")
    errors = 0
    for path in sorted(files):
        for line, message in check(path):
            print(f"{path.relative_to(ROOT)}:{line}: {message}")
            errors += 1
    print(f"Checked {len(files)} README files, {errors} problems")
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
