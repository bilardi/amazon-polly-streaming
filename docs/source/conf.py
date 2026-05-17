"""Sphinx configuration for amazon-polly-streaming docs."""

from __future__ import annotations

import sys
from pathlib import Path

# Make the package importable for autodoc when running locally without
# `pip install .` (e.g. `make doc` via `uv run sphinx-build`).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

project = "amazon-polly-streaming"
copyright = "2026, Alessandra Bilardi"  # noqa: A001
author = "Alessandra Bilardi"

version = "0.1.0"
release = "0.1.0"

master_doc = "index"

extensions = [
    "sphinx.ext.autosummary",
    "sphinx.ext.autodoc",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
]

exclude_patterns: list[str] = []

html_theme = "sphinx_rtd_theme"

autodoc_default_options = {
    "members": True,
    "member-order": "bysource",
    "show-inheritance": True,
}
autodoc_typehints = "description"
autosummary_generate = True

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "botocore": (
        "https://botocore.amazonaws.com/v1/documentation/api/latest",
        None,
    ),
}
