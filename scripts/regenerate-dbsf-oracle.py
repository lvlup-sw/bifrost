"""Compatibility entry point for protected pipelines that read their plan from main."""
import os
from pathlib import Path
import sys


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    os.execvp("dotnet", ["dotnet", "run", "-c", "Release", "--project",
                         "eng/Bifrost.DbsfOracle", "--", *sys.argv[1:]])
