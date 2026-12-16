"""Offline bilingual Hutao Studio developer & observability console (`hutaoapi.studio`).

Mounts at `/_studio` (configurable):
- Live route inventory, scheduler status, task queue stats, cache hit rate, scheduler stats
- Interactive WebSocket live debugger & SSE stream viewer
- Zero CDN, self-contained HTML/CSS/JS, Chinese default + English toggle
"""

from __future__ import annotations

from html import escape
import json
import sys

from .rust import _native
from .rust._responses import HTMLResponse

__all__ = ["mount_studio", "render_studio_html"]

_STUDIO_TEMPLATE = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__ - Hutao Studio</title>
<style>
:root{--bg:#0f172a;--card:#1e293b;--line:#334155;--fg:#f1f5f9;--muted:#94a3b8;--accent:#38bdf8;--ok:#34d399;--err:#f87171}
*{box-sizing:border-box}body{margin:0;font:14px/1.5 system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--fg)}
header{display:flex;justify-content:space-between;align-items:center;padding:14px 20px;border-bottom:1px solid var(--line);background:#0b1220}
.wrap{max-width:1200px;margin:0 auto;padding:18px;display:grid;gap:16px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px}
h2{margin:0 0 10px;font-size:15px;color:var(--accent)}
.btn{background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 12px;cursor:pointer;font-size:13px}
.btn.sec{background:#334155}
input,textarea{width:100%;background:#0f172a;color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:7px 9px;font-family:ui-monospace,monospace;font-size:13px}
pre{background:#0b1220;border:1px solid var(--line);border-radius:6px;padding:10px;max-height:240px;overflow:auto;margin:8px 0 0;font-size:12px}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line)}
.row{display:flex;gap:8px;align-items:center;margin-top:8px}
.pill{display:inline-block;padding:2px 8px;border-radius:999px;background:#1e3a5f;color:#7dd3fc;font-size:12px;margin-right:4px}
</style>
</head>
<body>
<header>
  <div><strong>Hutao Studio</strong> <span class="pill" id="ver"></span></div>
  <div class="row" style="margin:0">
    <button class="btn sec" id="refreshBtn">刷新指标</button>
    <button class="btn sec" id="langBtn">EN</button>
  </div>
</header>
<div class="wrap">
  <div class="grid">
    <div class="card"><h2 data-i="runtime">运行时状态</h2><pre id="runtimeBox">...</pre></div>
    <div class="card"><h2 data-i="cache">缓存与调度</h2><pre id="cacheBox">...</pre></div>
    <div class="card"><h2 data-i="tasks">定时任务与队列</h2><pre id="tasksBox">...</pre></div>
  </div>
  <div class="card">
    <h2 data-i="routes">路由总览</h2>
    <table><thead><tr><th>Method</th><th>Path</th><th>Name</th></tr></thead><tbody id="routeBody"></tbody></table>
  </div>
  <div class="grid">
    <div class="card">
      <h2 data-i="wsTitle">WebSocket 在线调试器</h2>
      <input id="wsUrl" placeholder="ws://127.0.0.1:8000/ws">
      <div class="row">
        <button class="btn" id="wsConn">连接</button>
        <button class="btn sec" id="wsDisc">断开</button>
      </div>
      <div class="row">
        <input id="wsMsg" placeholder='{"type":"ping"}'>
        <button class="btn" id="wsSend">发送</button>
      </div>
      <pre id="wsLog"></pre>
    </div>
    <div class="card">
      <h2 data-i="sseTitle">SSE 流实时查看器</h2>
      <input id="sseUrl" placeholder="/events">
      <div class="row">
        <button class="btn" id="sseConn">订阅</button>
        <button class="btn sec" id="sseDisc">停止</button>
      </div>
      <pre id="sseLog"></pre>
    </div>
  </div>
</div>
<script>
const API = __API_URL__;
let lang = "zh";
const I18N = {
  zh: {runtime:"运行时状态",cache:"缓存与调度",tasks:"定时任务与队列",routes:"路由总览",wsTitle:"WebSocket 在线调试器",sseTitle:"SSE 流实时查看器",refresh:"刷新指标",lang:"EN"},
  en: {runtime:"Runtime Status",cache:"Cache & Scheduler",tasks:"Cron & TaskQueue",routes:"Registered Routes",wsTitle:"WebSocket Debugger",sseTitle:"SSE Live Viewer",refresh:"Refresh",lang:"中文"}
};
function applyLang(){
  const t = I18N[lang];
  document.querySelectorAll("[data-i]").forEach(el => { el.textContent = t[el.dataset.i] || el.textContent; });
  document.getElementById("refreshBtn").textContent = t.refresh;
  document.getElementById("langBtn").textContent = t.lang;
}
document.getElementById("langBtn").onclick = () => { lang = lang === "zh" ? "en" : "zh"; applyLang(); };
async function load(){
  const r = await fetch(API);
  const d = await r.json();
  document.getElementById("ver").textContent = "v" + d.version + " · " + (d.features || []).join(",");
  document.getElementById("runtimeBox").textContent = JSON.stringify({python:d.python, gil_enabled:d.gil_enabled, io_workers:d.io_workers, routes:d.route_count}, null, 2);
  document.getElementById("cacheBox").textContent = JSON.stringify({cache:d.cache, sync_scheduler:d.sync_scheduler}, null, 2);
  document.getElementById("tasksBox").textContent = JSON.stringify({cron_jobs:d.cron_jobs, task_queue:d.task_queue}, null, 2);
  const tb = document.getElementById("routeBody");
  tb.innerHTML = (d.routes || []).map(x => `<tr><td>${x.methods.join(",")}</td><td>${x.path}</td><td>${x.name}</td></tr>`).join("");
}
document.getElementById("refreshBtn").onclick = load;
const wsProto = location.protocol === "https:" ? "wss://" : "ws://";
document.getElementById("wsUrl").value = wsProto + location.host + "/ws";
let ws = null;
const wsLog = (m) => { const el = document.getElementById("wsLog"); el.textContent += m + "\n"; el.scrollTop = el.scrollHeight; };
document.getElementById("wsConn").onclick = () => {
  if (ws) ws.close();
  ws = new WebSocket(document.getElementById("wsUrl").value);
  ws.onopen = () => wsLog("[OPEN]");
  ws.onmessage = (e) => wsLog("<< " + e.data);
  ws.onclose = (e) => wsLog("[CLOSE " + e.code + "]");
  ws.onerror = () => wsLog("[ERROR]");
};
document.getElementById("wsDisc").onclick = () => { if (ws) ws.close(); };
document.getElementById("wsSend").onclick = () => {
  const txt = document.getElementById("wsMsg").value;
  if (ws && ws.readyState === 1) { ws.send(txt); wsLog(">> " + txt); }
};
let es = null;
const sseLog = (m) => { const el = document.getElementById("sseLog"); el.textContent += m + "\n"; el.scrollTop = el.scrollHeight; };
document.getElementById("sseConn").onclick = () => {
  if (es) es.close();
  es = new EventSource(document.getElementById("sseUrl").value);
  es.onopen = () => sseLog("[CONNECTED]");
  es.onmessage = (e) => sseLog("<< [" + (e.lastEventId || "-") + "] " + e.data);
  es.onerror = () => sseLog("[ERROR]");
};
document.getElementById("sseDisc").onclick = () => { if (es) { es.close(); sseLog("[CLOSED]"); } };
load();
</script>
</body></html>"""


def render_studio_html(title: str, api_url: str) -> bytes:
    html = _STUDIO_TEMPLATE.replace("__TITLE__", escape(title)).replace(
        "__API_URL__", json.dumps(api_url).replace("<", "\\u003c")
    )
    return html.encode("utf-8")


def mount_studio(app, *, path: str = "/_studio", scheduler=None, task_queue=None, cache=None):
    """Register offline Hutao Studio HTML and JSON status routes on `app`."""
    base = path.rstrip("/") or "/_studio"
    api_path = f"{base}/api/status"

    @app.get(base, include_in_schema=False)
    async def _studio_page():
        title = app._api_info.get("title", "HutaoAPI")
        return HTMLResponse(render_studio_html(title, api_path))

    @app.get(api_path, include_in_schema=False)
    async def _studio_status():
        from . import __version__

        routes = []
        for r in app.routes:
            if hasattr(r, "methods"):
                routes.append({"path": r.path, "methods": sorted(r.methods), "name": r.name})
            elif hasattr(r, "path"):
                routes.append({"path": r.path, "methods": ["WS/MOUNT"], "name": getattr(r, "name", "")})
        gil_fn = getattr(sys, "_is_gil_enabled", None)
        return {
            "version": __version__,
            "python": sys.version.splitlines()[0],
            "gil_enabled": bool(gil_fn()) if callable(gil_fn) else True,
            "features": _native.build_features() if hasattr(_native, "build_features") else [],
            "io_workers": getattr(app, "_io_workers", 1),
            "route_count": len(routes),
            "routes": routes,
            "cache": cache.stats() if cache is not None and hasattr(cache, "stats") else None,
            "sync_scheduler": app.scheduler_stats() if hasattr(app, "scheduler_stats") else None,
            "cron_jobs": scheduler.status() if scheduler is not None and hasattr(scheduler, "status") else [],
            "task_queue": task_queue.stats() if task_queue is not None and hasattr(task_queue, "stats") else None,
        }

    return base
