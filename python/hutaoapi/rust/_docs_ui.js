const I18N = {
  zh: {
    pageTitle: "接口文档",
    endpoints: "个接口",
    openapi: "OpenAPI 规范",
    authBtn: "身份认证",
    authActive: "已配置认证",
    langBtn: "English",
    searchPh: "搜索接口路径、摘要、说明或分组...",
    all: "全部",
    authLabel: "Bearer 令牌",
    authPh: "输入访问令牌（不含 Bearer 前缀）",
    save: "保存",
    clear: "清除",
    defaultTag: "默认接口",
    expand: "展开调试",
    collapse: "收起",
    params: "请求参数",
    noParams: "无路径、查询或请求头参数",
    reqBody: "请求体 (JSON)",
    reqForm: "表单与文件上传",
    reqUrlForm: "表单数据 (x-www-form-urlencoded)",
    chooseFile: "选择文件",
    chooseFiles: "选择多个文件",
    binaryResp: "二进制响应",
    send: "发送请求",
    sending: "请求中...",
    copyCurl: "复制 cURL",
    copied: "已复制",
    respTitle: "响应结果",
    respWait: "点击「发送请求」后在此查看状态码、耗时与响应内容",
    respSchema: "响应定义",
    required: "必填",
    optional: "可选",
    noMatch: "没有匹配的接口",
    loadErr: "加载 OpenAPI 规范失败：",
    status: "状态码",
    elapsed: "耗时",
    headers: "响应头",
    successfulResponse: "请求成功",
    validationError: "请求参数校验失败",
    emptyResponse: "无响应内容",
    requestError: "请求失败"
  },
  en: {
    pageTitle: "API Docs",
    endpoints: "endpoints",
    openapi: "OpenAPI JSON",
    authBtn: "Authorize",
    authActive: "Authorized",
    langBtn: "中文",
    searchPh: "Filter by path, summary, description, or tag...",
    all: "ALL",
    authLabel: "Bearer Token",
    authPh: "Enter bearer token (without Bearer prefix)",
    save: "Save",
    clear: "Clear",
    defaultTag: "Default",
    expand: "Try it",
    collapse: "Close",
    params: "Parameters",
    noParams: "No path, query, or header parameters",
    reqBody: "Request Body (JSON)",
    reqForm: "Multipart Form / File Upload",
    reqUrlForm: "Form Data (x-www-form-urlencoded)",
    chooseFile: "Choose file",
    chooseFiles: "Choose files",
    binaryResp: "Binary response",
    send: "Send Request",
    sending: "Sending...",
    copyCurl: "Copy cURL",
    copied: "Copied",
    respTitle: "Response",
    respWait: "Click 'Send Request' to inspect status, latency, and response body",
    respSchema: "Response Definitions",
    required: "required",
    optional: "optional",
    noMatch: "No matching endpoints",
    loadErr: "Failed to load OpenAPI spec: ",
    status: "Status",
    elapsed: "Time",
    headers: "Headers",
    successfulResponse: "Successful Response",
    validationError: "Validation Error",
    emptyResponse: "Empty response",
    requestError: "Request failed"
  }
};

const defaultLang = window.__HUTAO_DOCS_LANGUAGE__ === "en" ? "en" : "zh";
const languageKey = "hutaoapi_docs_lang:" + window.__HUTAO_SCHEMA_URL__;
const savedLang = localStorage.getItem(languageKey);
let lang = savedLang === "zh" || savedLang === "en" ? savedLang : defaultLang;
let token = localStorage.getItem("hutaoapi_docs_token") || "";
let activeMethod = "ALL";
let queryText = "";
let spec = null;
const openOps = new Set();

const t = (k) => I18N[lang][k] || k;
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));

function responseDescription(description) {
  for (const key of ["successfulResponse", "validationError"]) {
    if (description === I18N[defaultLang][key]) return t(key);
  }
  return description || "";
}

function resolveRef(schema, root) {
  if (!schema || typeof schema !== "object") return {};
  if (schema.$ref && typeof schema.$ref === "string") {
    const parts = schema.$ref.replace(/^#\//, "").split("/");
    let cur = root;
    for (const p of parts) cur = cur && cur[p];
    return resolveRef(cur || {}, root);
  }
  return schema;
}

function sampleValue(schema, root, depth = 0) {
  if (depth > 4) return {};
  const s = resolveRef(schema, root);
  if (s.default !== undefined) return s.default;
  if (Array.isArray(s.examples) && s.examples.length) return s.examples[0];
  if (Array.isArray(s.enum) && s.enum.length) return s.enum[0];
  if (Array.isArray(s.anyOf) && s.anyOf.length) {
    const nonNull = s.anyOf.find((x) => x && x.type !== "null") || s.anyOf[0];
    return sampleValue(nonNull, root, depth + 1);
  }
  if (s.type === "object" || s.properties) {
    const out = {};
    for (const [k, v] of Object.entries(s.properties || {})) out[k] = sampleValue(v, root, depth + 1);
    return out;
  }
  if (s.type === "array") return [sampleValue(s.items || {}, root, depth + 1)];
  if (s.type === "integer") return s.minimum ?? 0;
  if (s.type === "number") return s.minimum ?? 0.0;
  if (s.type === "boolean") return true;
  if (s.type === "string") return "";
  return {};
}

function isBinarySchema(schema, root) {
  const s = resolveRef(schema, root);
  if (s.format === "binary" || s.contentMediaType) return true;
  if (Array.isArray(s.anyOf)) return s.anyOf.some((x) => isBinarySchema(x, root));
  return false;
}

function isBinaryArraySchema(schema, root) {
  const s = resolveRef(schema, root);
  if (s.type === "array" && isBinarySchema(s.items || {}, root)) return true;
  if (Array.isArray(s.anyOf)) return s.anyOf.some((x) => isBinaryArraySchema(x, root));
  return false;
}

function renderBodySection(op, root) {
  const content = (op.requestBody && op.requestBody.content) || {};
  const multipart = content["multipart/form-data"];
  const urlForm = content["application/x-www-form-urlencoded"];
  const jsonBody = content["application/json"];
  if (multipart && multipart.schema) {
    const s = resolveRef(multipart.schema, root);
    const reqSet = new Set(s.required || []);
    const props = Object.entries(s.properties || {});
    return `
      <h4 style="margin-top:12px">${t("reqForm")} <span class="pill neutral">multipart/form-data</span></h4>
      <div data-bodykind="multipart">
        ${props.map(([name, rawProp]) => {
          const prop = resolveRef(rawProp, root);
          const isReq = reqSet.has(name);
          const multiFile = isBinaryArraySchema(prop, root);
          const singleFile = !multiFile && isBinarySchema(prop, root);
          const typeLabel = multiFile ? "file[]" : singleFile ? "file" : (prop.type || "string");
          const defVal = prop.default !== undefined ? esc(prop.default) : "";
          const inputHtml = (multiFile || singleFile)
            ? `<input type="file" ${multiFile ? "multiple" : ""} data-fname="${esc(name)}" data-fkind="${multiFile ? "files" : "file"}">`
            : (prop.type === "boolean"
              ? `<select data-fname="${esc(name)}" data-fkind="text"><option value="">--</option><option value="true" ${defVal === "true" ? "selected" : ""}>true</option><option value="false" ${defVal === "false" ? "selected" : ""}>false</option></select>`
              : `<input data-fname="${esc(name)}" data-fkind="text" value="${defVal}" placeholder="${esc(prop.description || "")}">`);
          return `
            <div class="field">
              <label>
                <span>${esc(name)} <span class="pill neutral">form / ${esc(typeLabel)}</span></span>
                <span class="${isReq ? "req" : ""}">${isReq ? t("required") : t("optional")}</span>
              </label>
              ${inputHtml}
            </div>`;
        }).join("")}
      </div>`;
  }
  if (urlForm && urlForm.schema) {
    const s = resolveRef(urlForm.schema, root);
    const reqSet = new Set(s.required || []);
    const props = Object.entries(s.properties || {});
    return `
      <h4 style="margin-top:12px">${t("reqUrlForm")}</h4>
      <div data-bodykind="urlencoded">
        ${props.map(([name, rawProp]) => {
          const prop = resolveRef(rawProp, root);
          const isReq = reqSet.has(name);
          const defVal = prop.default !== undefined ? esc(prop.default) : "";
          return `
            <div class="field">
              <label>
                <span>${esc(name)} <span class="pill neutral">form / ${esc(prop.type || "string")}</span></span>
                <span class="${isReq ? "req" : ""}">${isReq ? t("required") : t("optional")}</span>
              </label>
              <input data-fname="${esc(name)}" data-fkind="text" value="${defVal}" placeholder="${esc(prop.description || "")}">
            </div>`;
        }).join("")}
      </div>`;
  }
  if (jsonBody) {
    const bodySample = JSON.stringify(sampleValue(jsonBody.schema, root), null, 2);
    return `
      <h4 style="margin-top:12px">${t("reqBody")}</h4>
      <div class="field" data-bodykind="json"><textarea data-body="1">${esc(bodySample)}</textarea></div>`;
  }
  return "";
}

function collectOps() {
  const list = [];
  for (const [path, methods] of Object.entries(spec.paths || {})) {
    for (const [m, op] of Object.entries(methods || {})) {
      const method = m.toUpperCase();
      if (!["GET","POST","PUT","PATCH","DELETE","HEAD","OPTIONS"].includes(method)) continue;
      list.push({ id: `${method} ${path}`, method, path, op });
    }
  }
  return list;
}

function render() {
  document.documentElement.lang = lang === "zh" ? "zh-CN" : "en";
  const ops = spec ? collectOps() : [];
  const info = (spec && spec.info) || { title: window.__HUTAO_TITLE__, version: "" };
  document.title = `${info.title || "HutaoAPI"} - ${t("pageTitle")}`;

  const filtered = ops.filter(({ method, path, op }) => {
    if (activeMethod !== "ALL" && method !== activeMethod) return false;
    if (!queryText) return true;
    const hay = `${method} ${path} ${op.summary || ""} ${op.description || ""} ${(op.tags || []).join(" ")}`.toLowerCase();
    return hay.includes(queryText.toLowerCase());
  });

  const groups = new Map();
  for (const item of filtered) {
    const tag = (item.op.tags && item.op.tags[0]) || t("defaultTag");
    if (!groups.has(tag)) groups.set(tag, []);
    groups.get(tag).push(item);
  }

  let html = `
    <div class="hero">
      <div>
        <h1 class="hero-title">${esc(info.title || "HutaoAPI")}</h1>
        ${info.description ? `<p>${esc(info.description)}</p>` : ""}
        <div class="hero-meta">
          ${info.version ? `<span class="pill">v${esc(info.version)}</span>` : ""}
          <span class="pill neutral">OpenAPI ${esc((spec && spec.openapi) || "3.1.0")}</span>
          <span class="pill neutral">${ops.length} ${t("endpoints")}</span>
          <a class="pill neutral" style="text-decoration:none" href="${esc(window.__HUTAO_SCHEMA_URL__)}" target="_blank">${t("openapi")}</a>
        </div>
      </div>
      <div class="hero-actions">
        <button class="btn ${token ? "active" : ""}" id="btn-auth">${token ? t("authActive") : t("authBtn")}</button>
        <button class="btn" id="btn-lang">${t("langBtn")}</button>
      </div>
    </div>
    <div class="auth-bar" id="auth-bar">
      <strong>${t("authLabel")}</strong>
      <input class="search" id="auth-input" value="${esc(token)}" placeholder="${t("authPh")}">
      <button class="btn primary" id="auth-save">${t("save")}</button>
      <button class="btn" id="auth-clear">${t("clear")}</button>
    </div>
    <div class="toolbar">
      <input class="search" id="search-input" value="${esc(queryText)}" placeholder="${t("searchPh")}">
      <div class="methods">
        ${["ALL","GET","POST","PUT","PATCH","DELETE"].map((m) =>
          `<button class="btn ${activeMethod === m ? "active" : ""}" data-method="${m}">${m === "ALL" ? t("all") : m}</button>`
        ).join("")}
      </div>
    </div>
  `;

  if (!filtered.length) {
    html += `<div class="empty">${t("noMatch")}</div>`;
  } else {
    for (const [tag, items] of groups.entries()) {
      html += `<section class="tag-section"><h2 class="tag-head">${esc(tag)} <span class="pill neutral">${items.length}</span></h2>`;
      for (const item of items) {
        const isOpen = openOps.has(item.id);
        const params = item.op.parameters || [];
        const bodyHtml = renderBodySection(item.op, spec);
        const respCodes = Object.entries(item.op.responses || {}).map(([code, def]) =>
          `<span class="pill ${code.startsWith("2") ? "code-ok" : code.startsWith("4") ? "code-warn" : "code-err"}">${esc(code)} ${esc(responseDescription(def.description))}</span>`
        ).join(" ");

        html += `
          <div class="op-card ${isOpen ? "open" : ""}" data-op="${esc(item.id)}">
            <div class="op-head" data-toggle="${esc(item.id)}">
              <span class="m-badge m-${item.method}">${item.method}</span>
              <span class="op-path">${esc(item.path)}</span>
              <span class="op-sum">${esc(item.op.summary || "")}</span>
              <span class="op-toggle">${isOpen ? t("collapse") : t("expand")}</span>
            </div>
            <div class="op-body">
              ${item.op.description && item.op.description !== item.op.summary ? `<p style="margin:0 0 12px;color:var(--muted)">${esc(item.op.description)}</p>` : ""}
              <div class="grid">
                <div class="box">
                  <h4>${t("params")}</h4>
                  ${params.length ? params.map((p) => `
                    <div class="field">
                      <label>
                        <span>${esc(p.name)} <span class="pill neutral">${esc(p.in)} / ${esc((p.schema && p.schema.type) || "string")}</span></span>
                        <span class="${p.required ? "req" : ""}">${p.required ? t("required") : t("optional")}</span>
                      </label>
                      <input data-pin="${esc(p.in)}" data-pname="${esc(p.name)}" value="${p.schema && p.schema.default !== undefined ? esc(p.schema.default) : ""}" placeholder="${esc(p.description || "")}">
                    </div>
                  `).join("") : `<div style="color:var(--muted);font-size:13px;margin-bottom:10px">${t("noParams")}</div>`}
                  ${bodyHtml}
                  <div class="actions">
                    <button class="btn primary" data-send="${esc(item.id)}">${t("send")}</button>
                    <button class="btn" data-curl="${esc(item.id)}">${t("copyCurl")}</button>
                  </div>
                </div>
                <div class="box">
                  <h4>${t("respTitle")}</h4>
                  <div class="resp-meta" data-rmeta="1">${respCodes}</div>
                  <pre data-rout="1">${t("respWait")}</pre>
                </div>
              </div>
            </div>
          </div>`;
      }
      html += `</section>`;
    }
  }

  document.getElementById("app").innerHTML = html;
  bindEvents(ops);
}

function buildRequest(card, item) {
  let urlPath = item.path;
  const query = new URLSearchParams();
  const headers = {};
  if (token) headers["Authorization"] = `Bearer ${token}`;

  card.querySelectorAll("input[data-pname]").forEach((el) => {
    const val = el.value;
    const loc = el.dataset.pin;
    const name = el.dataset.pname;
    if (loc === "path") {
      urlPath = urlPath.replace(`{${name}}`, encodeURIComponent(val));
    } else if (loc === "query" && val !== "") {
      query.append(name, val);
    } else if (loc === "header" && val !== "") {
      headers[name] = val;
    }
  });
  const qs = query.toString();
  const url = qs ? `${urlPath}?${qs}` : urlPath;
  const bodyBox = card.querySelector("[data-bodykind]");
  let body = undefined;
  const curlExtra = [];
  if (bodyBox && !["GET", "HEAD"].includes(item.method)) {
    const kind = bodyBox.dataset.bodykind;
    if (kind === "multipart") {
      const fd = new FormData();
      bodyBox.querySelectorAll("[data-fname]").forEach((el) => {
        const name = el.dataset.fname;
        const fkind = el.dataset.fkind;
        if (fkind === "file" || fkind === "files") {
          for (const file of (el.files || [])) {
            fd.append(name, file, file.name);
            curlExtra.push(`-F '${name}=@${file.name}'`);
          }
        } else if (el.value !== "") {
          fd.append(name, el.value);
          curlExtra.push(`-F '${name}=${el.value.replace(/'/g, "'\\''")}'`);
        }
      });
      body = fd;
    } else if (kind === "urlencoded") {
      const form = new URLSearchParams();
      bodyBox.querySelectorAll("[data-fname]").forEach((el) => {
        if (el.value !== "") {
          form.append(el.dataset.fname, el.value);
          curlExtra.push(`--data-urlencode '${el.dataset.fname}=${el.value.replace(/'/g, "'\\''")}'`);
        }
      });
      headers["Content-Type"] = "application/x-www-form-urlencoded";
      body = form.toString();
    } else {
      const bodyEl = bodyBox.querySelector("textarea[data-body]");
      if (bodyEl) {
        headers["Content-Type"] = "application/json";
        body = bodyEl.value;
        curlExtra.push(`-d '${body.replace(/'/g, "'\\''")}'`);
      }
    }
  }
  return { url, headers, body, curlExtra };
}

function bindEvents(ops) {
  const byId = new Map(ops.map((o) => [o.id, o]));
  document.getElementById("btn-lang").onclick = () => {
    lang = lang === "zh" ? "en" : "zh";
    localStorage.setItem(languageKey, lang);
    render();
  };
  document.getElementById("btn-auth").onclick = () => {
    document.getElementById("auth-bar").classList.toggle("open");
  };
  document.getElementById("auth-save").onclick = () => {
    token = document.getElementById("auth-input").value.trim();
    localStorage.setItem("hutaoapi_docs_token", token);
    render();
  };
  document.getElementById("auth-clear").onclick = () => {
    token = "";
    localStorage.removeItem("hutaoapi_docs_token");
    render();
  };
  const search = document.getElementById("search-input");
  search.oninput = (e) => {
    queryText = e.target.value;
    const pos = e.target.selectionStart;
    render();
    const s2 = document.getElementById("search-input");
    s2.focus();
    s2.setSelectionRange(pos, pos);
  };
  document.querySelectorAll("[data-method]").forEach((btn) => {
    btn.onclick = () => { activeMethod = btn.dataset.method; render(); };
  });
  document.querySelectorAll("[data-toggle]").forEach((head) => {
    head.onclick = () => {
      const id = head.dataset.toggle;
      if (openOps.has(id)) openOps.delete(id); else openOps.add(id);
      render();
    };
  });
  async function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch (_) {}
    }
    try {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.top = "-9999px";
      ta.style.left = "-9999px";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      ta.setSelectionRange(0, text.length);
      const ok = document.execCommand("copy");
      document.body.removeChild(ta);
      if (ok) return true;
    } catch (_) {}
    try { window.prompt(t("copyCurl"), text); } catch (_) {}
    return false;
  }
  const shEsc = (s) => String(s).replace(/'/g, "'\\''");
  document.querySelectorAll("[data-curl]").forEach((btn) => {
    btn.onclick = async () => {
      const item = byId.get(btn.dataset.curl);
      const card = btn.closest(".op-card");
      const req = buildRequest(card, item);
      const fullUrl = req.url.startsWith("http") ? req.url : location.origin + req.url;
      const parts = [`curl -X ${item.method} '${shEsc(fullUrl)}'`];
      for (const [k, v] of Object.entries(req.headers)) parts.push(`-H '${shEsc(k)}: ${shEsc(v)}'`);
      for (const extra of (req.curlExtra || [])) parts.push(extra);
      const ok = await copyText(parts.join(" "));
      if (ok) {
        btn.textContent = t("copied");
        setTimeout(() => { btn.textContent = t("copyCurl"); }, 1200);
      }
    };
  });
  document.querySelectorAll("[data-send]").forEach((btn) => {
    btn.onclick = async () => {
      const item = byId.get(btn.dataset.send);
      const card = btn.closest(".op-card");
      const req = buildRequest(card, item);
      const metaEl = card.querySelector("[data-rmeta]");
      const outEl = card.querySelector("[data-rout]");
      btn.textContent = t("sending");
      btn.disabled = true;
      const t0 = performance.now();
      try {
        const resp = await fetch(req.url, { method: item.method, headers: req.headers, body: req.body });
        const ms = (performance.now() - t0).toFixed(1);
        const ct = resp.headers.get("content-type") || "";
        let pretty = "";
        if (/^(image|audio|video)\/|application\/(octet-stream|pdf|zip)/i.test(ct)) {
          const buf = await resp.arrayBuffer();
          pretty = `[${t("binaryResp")}: ${ct}, ${buf.byteLength} bytes]`;
        } else {
          const text = await resp.text();
          pretty = text;
          try { pretty = JSON.stringify(JSON.parse(text), null, 2); } catch {}
        }
        const cls = resp.status < 300 ? "code-ok" : resp.status < 500 ? "code-warn" : "code-err";
        metaEl.innerHTML = `<span class="pill ${cls}">${t("status")}: ${resp.status}</span><span class="pill neutral">${t("elapsed")}: ${ms} ms</span>`;
        outEl.textContent = pretty || t("emptyResponse");
      } catch (err) {
        metaEl.innerHTML = `<span class="pill code-err">${t("requestError")}</span>`;
        outEl.textContent = String(err);
      } finally {
        btn.textContent = t("send");
        btn.disabled = false;
      }
    };
  });
}

fetch(window.__HUTAO_SCHEMA_URL__)
  .then((r) => { if (!r.ok) throw new Error(r.status); return r.json(); })
  .then((data) => { spec = data; render(); })
  .catch((err) => { document.getElementById("app").innerHTML = `<div class="empty">${t("loadErr")}${esc(err)}</div>`; });
