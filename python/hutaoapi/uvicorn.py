"""Uvicorn-compatible module shim backed by HutaoAPI's native Rust HTTP server."""

from .rust.runner import run

__all__ = ["run"]

if __name__ == "__main__":
    from .__main__ import main
    main()
