# 贡献指南（Contributing to HutaoAPI）

> **简体中文（默认）** | [English](docs/en/CONTRIBUTING.md) | [返回首页](README.md)

感谢你对 HutaoAPI 的关注与贡献！为保证内核纯净、高性能与跨平台可维护性，所有 PR 需遵循以下工程约定。

## 1. 开发环境准备

- Python `>= 3.10`（建议 `3.12`）
- Rust 工具链 `>= 1.85`（`rustup`）
- 构建与测试工具：

```bash
pip install -U maturin pytest pydantic
maturin develop --release
pytest tests/ -q
```

## 2. 架构与代码红线

1. **零 Python 运行时依赖**：`pyproject.toml` 的 `[project.dependencies]` 保持为空；所有可选集成均置于 `[project.optional-dependencies]` 并惰性导入。
2. **纯 Rust 零 C 编译器构建**：新增 Cargo 依赖禁止引入需要本地 `gcc`/`clang`/`openssl-dev` 编译的 C 库（TLS 使用 `rustls` + `rustls-rustcrypto`，非对称签名使用纯 Rust `ed25519-dalek`），确保 Linux `manylinux2014` 与 Windows 便携 Rust 均可零障碍编译。
3. **安全回退与边界检查**：所有缓存、队列、请求体与上传缓冲区必须设置显式内存上限；避免在热路径频繁跨 FFI 传递极短对象造成负优化。
4. **类型存根同步**：凡向 Rust `_native` 模块新增类、方法或函数，必须同步更新 `python/hutaoapi/rust/_native.pyi`。
5. **诚实基准与测试覆盖**：性能宣称必须附带可复现脚本、环境说明与对照基线；新功能必须附带自动化单元测试，且需在 **未安装 `fastapi`/`uvicorn` 的环境** 与 **已安装 `pydantic>=2` 的环境** 分别通过。

## 3. 提交前检查清单

```bash
cargo check --locked
cargo check --locked --no-default-features
pytest tests/ -q
```

欢迎提交 Issue 讨论架构方案后再提大型 PR。
