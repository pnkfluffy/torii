"""Run the coordinator CLI from this checkout, whatever the current directory is.

`python3 -m coordinator` puts the current directory first on sys.path, so a
worker inside a job worktree would run the worktree's unmerged code.
"""
from pathlib import Path
import sys

sys.path[0] = str(Path(__file__).resolve().parents[1])

from coordinator.__main__ import main

raise SystemExit(main())
