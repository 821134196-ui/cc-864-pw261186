/* Vanilla real-time dashboard. All state is server-owned; SSE triggers refetch. */
(() => {
  "use strict";

  const $ = (selector) => document.querySelector(selector);
  let state = null;
  let refreshTimer = null;

  const ROLLOUT_LABELS = {
    idle: "未开始",
    running: "分批下发中",
    awaiting_publish: "批次完成 · 待发布",
    frozen: "已冻结",
    rolling_back: "回滚中",
    rolled_back: "回滚目标已下发",
    completed: "已全量发布",
    policy_snapshot: "策略反例快照",
  };

  const DELIVERY_LABELS = {
    pending: "待下发",
    delivered: "已下发待 ACK",
    acked: "已确认",
    apply_failed: "应用失败",
    incompatible: "不兼容",
    queued_offline: "离线排队",
    frozen: "已冻结",
  };

  function esc(value) {
    return String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#039;");
  }

  function pct(ratio) {
    return `${Math.round((Number(ratio) || 0) * 100)}%`;
  }

  function time(iso) {
    if (!iso) return "—";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function fullTime(iso) {
    if (!iso) return "";
    const date = new Date(iso);
    return Number.isNaN(date.getTime()) ? iso : date.toLocaleString("zh-CN", { hour12: false });
  }

  function toast(title, body = "", tone = "info", timeout = 4200) {
    const stack = $("#toastStack");
    const el = document.createElement("div");
    el.className = `toast ${tone === "error" ? "error" : tone === "success" ? "success" : ""}`;
    el.innerHTML = `<div class="toast-title">${esc(title)}</div>${
      body ? `<div class="toast-body">${esc(body)}</div>` : ""
    }`;
    stack.appendChild(el);
    window.setTimeout(() => el.remove(), timeout);
  }

  async function api(path, body) {
    const options = {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    };
    const response = await fetch(path, options);
    let data = null;
    try {
      data = await response.json();
    } catch {
      data = {};
    }
    if (!response.ok) {
      const missing = data?.details?.missing;
      let detail = data?.error || `HTTP ${response.status}`;
      if (Array.isArray(missing) && missing.length) {
        detail += `\n未确认：${missing.map((x) => x.clientId).join("、")}`;
      }
      throw new Error(detail);
    }
    return data;
  }

  async function refresh() {
    try {
      const response = await fetch("/api/state", { cache: "no-store" });
      state = await response.json();
      render();
    } catch (error) {
      $("#sseStatus").dataset.state = "closed";
      $("#sseStatus").querySelector("span").textContent = "状态加载失败";
    }
  }

  function scheduleRefresh() {
    if (refreshTimer) return;
    refreshTimer = window.setTimeout(async () => {
      refreshTimer = null;
      await refresh();
    }, 60);
  }

  function connectSse() {
    const source = new EventSource("/api/events");
    const pill = $("#sseStatus");
    source.addEventListener("open", () => {
      pill.dataset.state = "open";
      pill.querySelector("span").textContent = "SSE 实时连接";
    });
    source.addEventListener("update", scheduleRefresh);
    source.onerror = () => {
      pill.dataset.state = "closed";
      pill.querySelector("span").textContent = "重连中…";
    };
  }

  function deliveryByClient() {
    const map = {};
    for (const batch of state?.rollout?.batches || []) {
      for (const [id, delivery] of Object.entries(batch.deliveries || {})) {
        map[id] = { ...delivery, batch };
      }
    }
    return map;
  }

  function compatibilityV3(client) {
    const config = state.configs.find((c) => c.version === "v3");
    if (!config) return { compatible: true, missingCapabilities: [] };
    const missing = config.requiredCapabilities.filter(
      (cap) => !client.declaredCapabilities.includes(cap)
    );
    return {
      compatible: client.declaredSchemaVersion >= config.schemaVersion && missing.length === 0,
      missing,
      versionTooOld: client.declaredSchemaVersion < config.schemaVersion,
    };
  }

  function render() {
    if (!state) return;
    renderBanner();
    renderStats();
    renderClients();
    renderRollout();
    renderGate();
    renderSources();
    renderTimelines();
  }

  function renderBanner() {
    const rollout = state.rollout;
    const slot = $("#incidentBanner");
    if (rollout?.status === "frozen") {
      slot.innerHTML = `
        <div class="banner" role="alert">
          <div class="banner-icon">⛔</div>
          <div>
            <h2>后续批次已冻结，${esc(rollout.targetVersion)} 已撤销</h2>
            <p>${esc(rollout.freezeReason || "发现不兼容实例")}</p>
            <p>回滚目标：<code>${esc(rollout.rollbackVersion)}</code>；不兼容实例：${(
        rollout.incompatibleClientIds || []
      )
        .map((id) => `<code>${esc(id)}</code>`)
        .join("、")}</p>
          </div>
        </div>`;
    } else if (rollout?.status === "policy_snapshot") {
      slot.innerHTML = `<div class="banner" style="border-color: color-mix(in srgb, var(--warning) 45%, var(--border)); background: var(--warning-soft);">
        <div class="banner-icon">🧪</div>
        <div><h2>策略反例沙盘</h2><p>${esc(rollout.note || "")}</p></div>
      </div>`;
    } else if (rollout?.status === "rolled_back") {
      slot.innerHTML = `<div class="banner" style="border-color: color-mix(in srgb, var(--warning) 45%, var(--border)); background: var(--warning-soft);">
        <div class="banner-icon">↩️</div>
        <div><h2>回滚目标 ${esc(rollout.rollbackVersion)} 已成为期望版本</h2>
        <p>离线客户端重连时会先看到撤销名单，只拉取 ${esc(rollout.rollbackVersion)}。</p></div>
      </div>`;
    } else {
      slot.innerHTML = "";
    }
  }

  function renderStats() {
    const gate = state.gate;
    const rollout = state.rollout;
    const status = rollout ? ROLLOUT_LABELS[rollout.status] || rollout.status : "v2 stable · 可开始";
    $("#statCards").innerHTML = `
      <article class="stat-tile">
        <div class="stat-label">目标版本确认</div>
        <div class="stat-value">${gate.acked}/${gate.total}</div>
        <div class="stat-foot">${pct(gate.ackRatio)} · 严格多数线 &gt; 50%</div>
      </article>
      <article class="stat-tile" data-tone="${gate.safe.allowed ? "good" : "danger"}">
        <div class="stat-label">能力感知安全门禁</div>
        <div class="stat-value">${gate.safe.allowed ? "ALLOW" : "BLOCK"}</div>
        <div class="stat-foot">${esc(gate.safe.reason)}</div>
      </article>
      <article class="stat-tile" data-tone="${rollout?.status === "frozen" ? "danger" : rollout?.status === "completed" ? "good" : ""}">
        <div class="stat-label">发布状态</div>
        <div class="stat-value" style="font-size:22px">${esc(status)}</div>
        <div class="stat-foot">${rollout ? esc(rollout.id) : "当前安全版本 " + esc(state.activeSafeVersion)}</div>
      </article>
      <article class="stat-tile" data-tone="warning">
        <div class="stat-label">回滚目标 / 撤销名单</div>
        <div class="stat-value" style="font-size:24px">${esc(rollout?.rollbackVersion || state.activeSafeVersion)}</div>
        <div class="stat-foot">撤销：${state.revokedVersions.length ? state.revokedVersions.map(esc).join(", ") : "无"}</div>
      </article>`;
  }

  function renderClients() {
    const deliveries = deliveryByClient();
    const incompatibleIds = new Set(state.gate.incompatibleClients.map((x) => x.id));
    $("#fleetSummary").textContent = `${state.clients.filter((c) => c.online).length} 在线 / ${state.clients.length} 总数`;

    $("#clientRows").innerHTML = state.clients
      .map((client) => {
        const group = state.groups[client.group];
        const v3Config = state.configs.find((c) => c.version === "v3");
        const requiredCaps = v3Config?.requiredCapabilities || [];
        const compat = compatibilityV3(client);
        const incompatible = incompatibleIds.has(client.id) || !compat.compatible;
        const delivery = deliveries[client.id];
        const caps = (state.knownCapabilities || ["routing-v1", "routing-v2", "atomic-quota"])
          .map((cap) => {
            const checked = client.declaredCapabilities.includes(cap) ? "checked" : "";
            const missingRequired = requiredCaps.includes(cap) && !client.declaredCapabilities.includes(cap);
            const missing = missingRequired ? "missing" : "";
            const legacy = cap === "routing-v1" ? '<span class="tag">legacy</span>' : "";
            return `<label class="${missing}" title="${esc(cap)}"><input type="checkbox" data-client-cap data-id="${esc(client.id)}" value="${cap}" ${checked}>${esc(cap)} ${legacy}</label>`;
          })
          .join("");
        const versionOptions = [1, 2, 3]
          .map(
            (v) =>
              `<option value="${v}" ${client.declaredSchemaVersion === v ? "selected" : ""}>v${v}${
                v === 3 ? " · 可理解目标" : ""
              }</option>`
          )
          .join("");

        let deliveryBadge = "";
        let actionButton = "";
        if (delivery) {
          const label = DELIVERY_LABELS[delivery.status] || delivery.status;
          const tone =
            delivery.status === "acked"
              ? "good"
              : delivery.status === "incompatible" || delivery.status === "apply_failed"
              ? "bad"
              : delivery.status === "delivered"
              ? "info"
              : "warn";
          deliveryBadge = `<span class="status-text status-${tone}">${esc(label)}</span>
            <span class="batch-meta">${esc(delivery.batch.id)}</span>`;
          if ((delivery.status === "delivered" || delivery.status === "apply_failed") && client.online) {
            const label = delivery.status === "apply_failed" ? "重试并发送 ACK" : "发送 ACK";
            actionButton = `<button class="btn tiny primary" data-client-action="ack" data-id="${esc(client.id)}">${label}</button>`;
          }
        }

        const connection = client.online
          ? `<span class="status-text status-good">在线</span>`
          : `<span class="status-text status-muted">断线</span>`;
        const onlineButton = client.online
          ? `<button class="btn tiny ghost" data-client-action="offline" data-id="${esc(client.id)}">模拟断线</button>`
          : `<button class="btn tiny primary" data-client-action="reconnect" data-id="${esc(client.id)}">重连并拉取</button>`;

        return `<tr data-client-row="${esc(client.id)}">
          <td>
            <div class="client-id">${esc(client.name)}</div>
            <div class="group-line">
              ${client.critical ? '<span class="critical-mark">●</span>' : ""}
              <span>${esc(group?.label || client.group)}</span>
              <span>·</span><span>${esc(client.group)}</span>
            </div>
            ${incompatible ? `<div class="status-text status-bad" style="margin-top:5px">对 v3 不兼容${compat.missing.length ? "：缺 " + compat.missing.map(esc).join(",") : ""}${compat.versionTooOld ? "；版本过低" : ""}</div>` : ""}
          </td>
          <td>
            <div class="declaration-controls">
              <select data-client-version data-id="${esc(client.id)}" aria-label="切换 ${esc(client.id)} 声明版本">${versionOptions}</select>
              <div class="cap-checks">${caps}</div>
            </div>
          </td>
          <td>
            <div class="connection">
              ${connection}
              <span class="installed">已安装：<code>${esc(client.installedConfigVersion || "未知")}</code></span>
              ${onlineButton}
            </div>
          </td>
          <td><div class="delivery-cell">${deliveryBadge || '<span class="status-text status-muted">未进入交付</span>'}${actionButton}</div></td>
        </tr>`;
      })
      .join("");
  }

  function renderRollout() {
    const rollout = state.rollout;
    const pill = $("#rolloutPill");
    if (!rollout) {
      pill.innerHTML = '<span class="pill good">safe: v2</span>';
      const v3 = state.configs.find((c) => c.version === "v3");
      $("#rolloutPanel").innerHTML = `
        <div class="rollout-hero">
          <div class="hero-box"><div class="k">待发布配置</div><div class="v">v3</div><div class="sub">依赖能力：${v3.requiredCapabilities.map(esc).join("、")}</div></div>
          <div class="hero-box"><div class="k">自动确定的回滚目标</div><div class="v">v2</div><div class="sub">known-good stable · ${esc(v3.checksum)}</div></div>
        </div>
        <div class="rollout-actions"><button class="btn primary" data-action="start">开始第一批并检查兼容性</button></div>
        <p class="card-head p" style="color:var(--text-2)">批次按 canary → control → payment → data → edge → reporting 推进；当前批未全部 ACK 时不能进入下一批。</p>`;
      return;
    }

    const statusLabel = ROLLOUT_LABELS[rollout.status] || rollout.status;
    const pillTone = rollout.status === "frozen" ? "danger" : rollout.status === "completed" ? "good" : rollout.status === "policy_snapshot" ? "warning" : "info";
    pill.innerHTML = `<span class="pill ${pillTone}">${esc(statusLabel)}</span>`;

    let actions = "";
    if (rollout.status === "running") {
      actions = `
        <button class="btn primary" data-action="ack-batch">模拟本批兼容实例全部 ACK</button>
        <button class="btn good" data-action="advance">${
          rollout.currentBatchIndex === rollout.batches.length - 1 ? "完成批次检查" : "确认并推进下一批"
        }</button>`;
    } else if (rollout.status === "awaiting_publish") {
      actions = `<button class="btn good" data-action="publish" ${state.gate.safe.allowed ? "" : "disabled"}>通过安全门禁并发布</button>
        <span class="mini-pill ${state.gate.safe.allowed ? "good" : "danger"}">${state.gate.safe.allowed ? "门禁通过" : "门禁未通过"}</span>`;
    } else if (rollout.status === "frozen") {
      actions = `<button class="btn danger" data-action="rollback">执行回滚到 ${esc(rollout.rollbackVersion)}</button>`;
    }

    const frozenHint = rollout.status === "frozen"
      ? `<p style="margin:0 0 14px;color:var(--text-2);font-size:13px">验证重连保护：在客户端表找到 <code>reporting-1</code>（预置断线），点击“重连并拉取”，应收到 <strong>${esc(rollout.rollbackVersion)}</strong> 而不是已撤销的 ${esc(rollout.targetVersion)}。</p>`
      : "";

    const batches = (rollout.batches || [])
      .map((batch, index) => {
        const acked = batch.clientIds.filter((id) => batch.deliveries[id]?.status === "acked").length;
        const chips = batch.clientIds
          .map((id) => {
            const d = batch.deliveries[id] || { status: "pending" };
            return `<span class="chip" data-delivery="${esc(d.status)}" title="${esc(
              DELIVERY_LABELS[d.status] || d.status
            )}">${esc(id)} · ${esc(DELIVERY_LABELS[d.status] || d.status)}</span>`;
          })
          .join("");
        const current = index === rollout.currentBatchIndex ? "（当前）" : "";
        return `<article class="batch" data-status="${esc(batch.status)}">
          <div class="batch-head">
            <div><div class="batch-title">${esc(batch.id)} · ${esc(batch.label)}${current}</div>
            <div class="batch-meta">${batch.critical ? "关键分组 · " : ""}${acked}/${batch.clientIds.length} ACK</div></div>
            <span class="pill">${esc(DELIVERY_LABELS[batch.status] || batch.status)}</span>
          </div>
          <div class="client-chips">${chips}</div>
        </article>`;
      })
      .join("");

    $("#rolloutPanel").innerHTML = `
      <div class="rollout-hero">
        <div class="hero-box"><div class="k">目标版本</div><div class="v">${esc(rollout.targetVersion)}</div><div class="sub">${esc(rollout.id)}</div></div>
        <div class="hero-box"><div class="k">回滚目标</div><div class="v">${esc(rollout.rollbackVersion)}</div><div class="sub">冻结时自动选择最近 known-good</div></div>
      </div>
      <div class="rollout-actions">${actions}</div>
      ${frozenHint}
      <div class="batch-list">${batches || '<div class="empty">策略快照没有可推进批次；请使用顶部场景体验状态机。</div>'}</div>`;
  }

  function policyCard(title, rule, policy) {
    const passed = policy.passed;
    const mis = policy.wouldMisrelease;
    return `<article class="policy-card">
      <h3>${esc(title)}</h3>
      <div class="policy-rule">${esc(rule)}</div>
      <span class="verdict ${passed ? "pass" : "fail"}">${passed ? "✓ 规则通过" : "× 规则未通过"}</span>
      ${mis ? `<div class="false-release">⚠ 当前快照会被该规则误放行</div>` : ""}
      ${
        policy.misses?.length
          ? `<ul class="miss-list">${policy.misses.map((x) => `<li>${esc(x)}</li>`).join("")}</ul>`
          : '<p class="policy-rule" style="margin:0">未发现该规则视角下的遗漏。</p>'
      }
    </article>`;
  }

  function renderGate() {
    const gate = state.gate;
    const safeChecks = Object.entries(gate.checks)
      .map(([key, value]) => {
        const labels = {
          majorityFloor: "多数底线",
          criticalGroupsFullyAcked: "关键组全员 ACK",
          allClientsCompatible: "全部实例兼容",
          capabilityCoverage: "依赖能力覆盖",
          notFrozenOrRevoked: "未冻结/未撤销",
        };
        return `<div class="check-row"><span>${labels[key] || key}</span><strong class="${value ? "status-good" : "status-bad"}">${value ? "满足" : "未满足"}</strong></div>`;
      })
      .join("");

    $("#policyCards").innerHTML =
      policyCard("总确认数 / 多数", gate.majority.rule, gate.majority) +
      policyCard(
        "关键分组均有确认",
        "每个 critical group ≥ 1 个 ACK（代表制）",
        gate.criticalRepresented
      ) +
      policyCard(
        "关键分组全部确认",
        "每个 critical group 的全部成员 ACK",
        gate.criticalFull
      ) +
      `<article class="policy-card" style="border-color: color-mix(in srgb, var(--blue) 35%, var(--grid-line));">
        <h3>能力感知安全发布</h3>
        <div class="policy-rule">总数底线 + 关键组全员 + 当前兼容性 + 每项能力的持有来源组覆盖</div>
        <span class="verdict ${gate.safe.allowed ? "pass" : "fail"}">${gate.safe.allowed ? "✓ 允许全量发布" : "⛔ 阻止全量发布"}</span>
        <div class="safe-checks">${safeChecks}</div>
      </article>`;

    $("#capabilityCoverage").innerHTML = gate.capabilities
      .map((cap) => {
        const tone = cap.passed ? "good" : "bad";
        return `<div class="cap-row">
          <div class="cap-head">
            <span><strong>${esc(cap.label)}</strong> <code>${esc(cap.capability)}</code></span>
            <span class="cap-numbers">${cap.ackedSupporting}/${cap.supporting} 能力持有方已 ACK · ACK 覆盖 ${pct(cap.ackRatio)}</span>
          </div>
          <div class="bar"><i class="${tone}" style="width:${Math.max(2, cap.ackRatio * 100)}%"></i></div>
          <div class="owner-line">
            ${cap.ownerGroups
              .map(
                (g) =>
                  `<span class="owner-chip ${g.hasAck ? "yes" : "no"}">${g.hasAck ? "✓" : "×"} ${esc(
                    g.label
                  )} 来源组</span>`
              )
              .join("")}
          </div>
        </div>`;
      })
      .join("");

    $("#groupCoverage").innerHTML = gate.groups
      .map((group) => {
        const ratio = group.total ? group.acked / group.total : 0;
        return `<div class="group-coverage">
          <div class="top"><span>${group.critical ? "★ " : ""}${esc(group.label)}</span><span class="num">${group.acked}/${group.total}</span></div>
          <div class="bar"><i class="${group.fullyAcked ? "good" : ""}" style="width:${ratio * 100}%"></i></div>
        </div>`;
      })
      .join("");

    $("#policyConclusion").innerHTML = `
      <h3>比较结论：两种聚合规则分别会误放行什么？</h3>
      <div class="conclusion-grid">
        <div class="conclusion-box majority">
          <h4>仅看多数确认</h4>
          <p>高 ACK 总数会淹没少数失败域。即使某个关键分组零确认、仍有实例声明版本过低/缺少依赖能力，或部分客户端离线沉默，只要分母足够大，多数比例仍可能通过；它不能证明配置依赖的每项能力都被相应来源验证。</p>
        </div>
        <div class="conclusion-box critical">
          <h4>仅看关键分组全部确认</h4>
          <p>严格的“关键组全员 ACK”能挡住关键失败域缺口，但会误放行非关键分组中的长尾、离线或断线客户端，以及只由这些分组持有/接入的能力依赖。若把“分组确认”实现成每组仅一个代表 ACK，还会进一步误放行同组内未确认、异构或不兼容实例。</p>
        </div>
      </div>`;
  }

  function renderSources() {
    const rows = state.acks.slice(0, 40);
    if (!rows.length) {
      $("#sourceRows").innerHTML = '<tr><td colspan="5" class="empty">暂无确认；开始发布后点击“发送 ACK”或“模拟本批全部 ACK”。</td></tr>';
      return;
    }
    $("#sourceRows").innerHTML = rows
      .map((ack) => {
        const caps = ack.declaration.capabilities
          .map((cap) => `<span class="tag ok">${esc(cap)}</span>`)
          .join("");
        return `<tr>
          <td style="white-space:nowrap"><div>${time(ack.receivedAt)}</div><div class="timeline-time">${esc(ack.id)}</div></td>
          <td><div class="client-id">${esc(ack.clientName)}</div><div class="group-line">${ack.critical ? "★ " : ""}${esc(ack.group)}</div></td>
          <td><span class="pill ${ack.result === "failed" ? "danger" : "info"}">${esc(ack.configVersion)} · ${esc(ack.result || "applied")}</span>
            <div class="source-meta" style="margin-top:5px">ACK 时声明：<strong>${esc(ack.declaration.version)}</strong></div>
            <div class="cap-tags">${caps || '<span class="tag missing">无 v3 能力</span>'}</div>
          </td>
          <td><div class="source-meta">
            <span>渠道：<strong>${esc(ack.source.channel)}</strong></span>
            <span>IP：<code>${esc(ack.source.ip)}</code></span>
            <span>UA：<code>${esc(ack.source.userAgent)}</code></span>
            <span>请求：<code>${esc(ack.source.requestId)}</code></span>
          </div></td>
          <td><div>${esc(ack.batchLabel || ack.batchId)}</div><div class="timeline-time">${esc(ack.batchId)}</div></td>
        </tr>`;
      })
      .join("");
  }

  function renderTimelines() {
    $("#pullList").innerHTML = (state.pulls || []).length
      ? state.pulls
          .slice(0, 30)
          .map(
            (pull) => `<div class="timeline-item ${pull.action === "rollback" ? "bad" : pull.action === "deliver" ? "info" : ""}">
              <div class="timeline-message"><code>${esc(pull.clientId)}</code> → ${esc(pull.configVersion)} · ${esc(pull.action)}${
              pull.notServedVersion ? `（拒发 ${esc(pull.notServedVersion)}）` : ""
            }</div>
              <div class="timeline-time">${time(pull.at)} · ${esc(pull.source)}</div>
            </div>`
          )
          .join("")
      : '<div class="empty">暂无重连/拉取</div>';

    $("#eventList").innerHTML = state.events
      .slice(0, 35)
      .map((event) => {
        const tone = event.type.includes("frozen") ? "bad" : event.type.includes("completed") || event.type.includes("confirmed") ? "good" : "info";
        return `<div class="timeline-item ${tone}">
          <div class="timeline-message">${esc(event.message)}</div>
          <div class="timeline-time">${time(event.at)} · ${esc(event.type)}</div>
        </div>`;
      })
      .join("");
  }

  async function submitDeclaration(id) {
    const row = document.querySelector(`tr[data-client-row="${CSS.escape(id)}"]`);
    const version = Number(row.querySelector("select[data-client-version]").value);
    const capabilities = [...row.querySelectorAll("input[data-client-cap]:checked")].map((x) => x.value);
    try {
      await api(`/api/clients/${encodeURIComponent(id)}/declaration`, { schemaVersion: version, capabilities });
      await refresh();
    } catch (error) {
      toast("版本声明更新失败", error.message, "error", 6000);
      await refresh();
    }
  }

  document.addEventListener("click", async (event) => {
    const scenarioButton = event.target.closest("[data-scenario]");
    if (scenarioButton) {
      try {
        await api("/api/scenarios/load", { scenario: scenarioButton.dataset.scenario });
        toast("场景已载入", scenarioButton.textContent.trim(), "success");
        await refresh();
      } catch (error) {
        toast("场景载入失败", error.message, "error");
      }
      return;
    }

    const actionButton = event.target.closest("[data-action]");
    if (actionButton) {
      const action = actionButton.dataset.action;
      const paths = {
        start: ["/api/rollouts/start", { version: "v3" }],
        "ack-batch": ["/api/rollouts/ack-batch", {}],
        advance: ["/api/rollouts/advance", {}],
        publish: ["/api/rollouts/publish", {}],
        rollback: ["/api/rollouts/rollback", {}],
      };
      const [path, body] = paths[action] || [];
      if (!path) return;
      try {
        const result = await api(path, body);
        if (action === "ack-batch") {
          const skipped = result.skipped?.length ? `；跳过 ${result.skipped.length} 个不可确认实例` : "";
          toast("批次 ACK 已生成", `新增 ${result.created} 条带来源的确认${skipped}`, "success");
        }
        if (action === "rollback") toast("回滚已武装", "重连客户端将只收到 v2", "success");
        await refresh();
      } catch (error) {
        toast("操作被状态机拒绝", error.message, "error", 7000);
        await refresh();
      }
      return;
    }

    const clientButton = event.target.closest("[data-client-action]");
    if (clientButton) {
      const id = clientButton.dataset.id;
      const action = clientButton.dataset.clientAction;
      try {
        if (action === "offline") {
          await api(`/api/clients/${encodeURIComponent(id)}/online`, { online: false });
        } else if (action === "reconnect") {
          const decision = await api(`/api/clients/${encodeURIComponent(id)}/reconnect`, {});
          toast(
            "重连拉取结果",
            `${id} 收到 ${decision.configVersion} / ${decision.action}${
              decision.notServedVersion ? `；已阻止撤销版本 ${decision.notServedVersion}` : ""
            }`,
            decision.action === "rollback" ? "success" : "info",
            6000
          );
        } else if (action === "ack") {
          await api(`/api/clients/${encodeURIComponent(id)}/ack`, { channel: "ui-simulator" });
          toast("ACK 已记录", id, "success");
        }
        await refresh();
      } catch (error) {
        toast("客户端操作失败", error.message, "error", 6000);
        await refresh();
      }
    }
  });

  document.addEventListener("change", (event) => {
    const versionSelect = event.target.closest("select[data-client-version]");
    const capCheck = event.target.closest("input[data-client-cap]");
    const control = versionSelect || capCheck;
    if (control) submitDeclaration(control.dataset.id);
  });

  $("#copyApiExample").addEventListener("click", async () => {
    const example = `curl -X POST http://localhost:8000/api/clients/canary-1/ack \\\n  -H 'Content-Type: application/json' \\\n  -d '{"channel":"ci-agent"}'`;
    try {
      await navigator.clipboard.writeText(example);
      toast("已复制", "Agent ACK curl 示例", "success");
    } catch {
      toast("复制失败", example, "info", 8000);
    }
  });

  refresh().then(connectSse);
})();
