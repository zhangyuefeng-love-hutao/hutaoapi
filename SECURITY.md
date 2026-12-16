# 安全策略（Security Policy）

> **简体中文（默认）** | [English](docs/en/SECURITY.md) | [返回首页](README.md)

## 支持的版本

当前仅对最新次版本（`0.25.x`）提供安全修复与更新。

## 报告安全漏洞

如果你在 HutaoAPI 中发现了安全漏洞（例如 HTTP 请求走私、路径穿越、TLS/JWT 校验绕过、反代头伪造或 DoS 内存放大问题），请**不要**直接在公开 Issue 中披露利用细节。

请通过以下任一私密渠道联系维护者：
1. 在 GitHub 仓库页面点击 **Security → Advisories → Report a vulnerability** 提交私密安全通告；
2. 附上最小复现步骤、受影响版本、Python/OS 环境及预期影响范围。

我们将在收到报告后的 **72 小时内** 确认受理，并在修复验证后协调披露时间。

## 内置默认安全防护边界

- **请求体与上传硬上限**：默认 `max_body_bytes = 1 MiB`、`max_upload_bytes = 64 MiB`，防止内存耗尽。
- **静态文件路径保护**：`StaticFiles` 在 Rust 层进行规范化路径校验，拦截 `..` 目录穿越与符号链接逃逸。
- **反代头默认不信任**：`proxy_headers` 默认关闭；启用时默认仅信任 `127.0.0.1,::1`，需显式配置 `--forwarded-allow-ips`。
- **TLS 证书校验**：原生 `Client` / `AsyncClient` 默认开启证书链校验（内置 `webpki-roots`），禁止在生产环境使用 `verify=False`。
- **私有上传目录鉴权**：若通过 `/uploads` 暴露用户上传资源，生产应用必须挂载鉴权中间件并校验资源归属，切勿直接匿名开放私有目录。
