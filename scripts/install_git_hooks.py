"""Cài git pre-commit hook: chặn commit nếu lint/unit test FAIL."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
hook = ROOT / ".git" / "hooks" / "pre-commit"
if not hook.parent.exists():
    raise SystemExit("Not a git repository. Run 'git init' first.")
hook.write_text(
    "#!/bin/sh\n"
    "echo '[pre-commit] ruff + pytest'\n"
    "if python -m ruff --version >/dev/null 2>&1; then python -m ruff check src tests scripts || exit 1;\n"
    "else echo '[WARN] ruff not installed - skip lint'; fi\n"
    "python -m pytest -q || exit 1\n",
    encoding="utf-8",
)
hook.chmod(0o755)
print(f"Installed {hook}")
