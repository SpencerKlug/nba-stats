"""Ossie-aware metric runtime: load models, compile queries, optionally execute."""

from __future__ import annotations

from runtime.compile import compile_query
from runtime.model import SemanticModel, load_model

__all__ = ["SemanticModel", "compile_query", "load_model"]
__version__ = "0.1.0"
