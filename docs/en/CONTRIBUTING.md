# Contributing to HutaoAPI

> [简体中文（默认）](../../CONTRIBUTING.md) | **English** | [Home](README.md)

## Development Setup

- Python `>= 3.10` (3.12 recommended) & Rust `>= 1.85`
- Install dev tools & build editable extension:

```bash
pip install -U maturin pytest pydantic
maturin develop --release
pytest tests/ -q
```

## Engineering Rules

1. **Zero Python Runtime Dependencies**: Keep `[project.dependencies]` empty in `pyproject.toml`.
2. **Pure-Rust Zero-C-Compiler Builds**: Avoid Cargo crates requiring system `gcc`/`openssl-dev` so Linux `manylinux2014` and portable Windows toolchains build cleanly.
3. **Bounded Memory**: Every cache, queue, and buffer must enforce explicit capacity caps.
4. **Keep Type Stubs Synced**: Update `python/hutaoapi/rust/_native.pyi` whenever modifying PyO3 exports.
5. **Dual-Environment Verification**: Pass `cargo check --locked`, `cargo check --locked --no-default-features`, and `pytest tests/ -q` both without `fastapi` and with `pydantic>=2`.
