(() => {
  "use strict";

  const zh = /^(zh-cn|zh-hans)(-|$)/i.test(new URLSearchParams(location.search).get("lang") || navigator.language);
  const t = (en, cn) => zh && cn ? cn : en;
  const locale = t("en-US", "zh-CN");
  const states = new Map(Object.entries({
    Pending:"待处理", Queued:"排队中", Running:"运行中", Success:"成功", Succeeded:"成功",
    Failure:"失败", Failed:"失败", Cancelled:"已取消", Unknown:"未知", Manual:"手动",
    Schedule:"计划", Automation:"自动化", Admitted:"已接收", Approved:"已批准", Rejected:"已拒绝"
  }));
  const localized = value => zh ? states.get(value) ?? value : value;
  if (zh) localizeControls();

  function localizeControls() {
    document.documentElement.lang = locale;
    document.title = "Bifrost Inspector · 工作流和资源池";
    for (const node of document.querySelectorAll("[data-zh]")) node.textContent = node.dataset.zh;
    const attributes = new Map([
      ["Job invocation UUID", "任务调用 UUID"], ["All keys", "所有键"], ["Exact name", "准确名称"],
      ["Trigger operator burst probe", "触发突发流量探测"], ["Service telemetry summary", "服务遥测摘要"],
      ["Node kind legend", "节点类型图例"]
    ]);
    for (const name of ["placeholder", "aria-label", "title"]) {
      for (const node of document.querySelectorAll("[" + name + "]")) {
        const value = attributes.get(node.getAttribute(name));
        if (!value) continue;
        node.setAttribute(name, value);
      }
    }
  }

  const basePath = (document.body.dataset.basePath ?? "/bifrost").replace(/\/$/, "");
  const state = {
    workflows: [],
    selectedWorkflow: null,
    selectedNodeKey: null,
    pools: [],
    approvals: [],
  };

  const el = (id) => document.getElementById(id);

  async function fetchJson(path, options) {
    const response = await fetch(`${basePath}${path}`, options);
    if (!response.ok) {
      const text = await response.text();
      throw new Error(text || `HTTP ${response.status}`);
    }
    return response.json();
  }

  function showToast(message) {
    const toast = el("bf-toast");
    toast.textContent = message;
    toast.hidden = false;
    window.clearTimeout(showToast.timer);
    showToast.timer = window.setTimeout(() => {
      toast.hidden = true;
    }, 5000);
  }

  function clearChildren(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function make(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  let refreshInFlight;
  let refreshPending = false;
  let graphRequest = 0;

  function refreshAll() {
    refreshPending = true;
    refreshInFlight ??= drainRefreshes();
    return refreshInFlight;
  }

  async function refreshPendingDashboard() {
    try {
      await refreshDashboard();
    } catch (error) {
      if (!refreshPending) {
        throw error;
      }
    }
  }

  async function drainRefreshes() {
    try {
      while (refreshPending) {
        refreshPending = false;
        await refreshPendingDashboard();
      }
    } finally {
      refreshInFlight = undefined;
    }
  }

  async function refreshDashboard() {
    const results = await Promise.allSettled([
      fetchJson("/api/overview"),
      fetchJson("/api/workflows"),
      fetchJson("/api/pools"),
      fetchJson("/api/approvals"),
    ]);
    const [overview, workflows, pools, approvals] = results.map((result) => {
      if (result.status === "rejected") {
        throw result.reason;
      }
      return result.value;
    });

    el("bf-title").textContent = overview.title || "Bifrost Inspector";
    el("bf-env-badge").textContent = overview.environment || t("Development", "开发环境");
    el("bf-service-key").textContent = overview.serviceKey;
    el("bf-digest").textContent = (overview.graphDigest || "").slice(0, 16);

    const totalActive = pools.reduce((acc, p) => acc + p.activeWorkers, 0);
    const totalPending = pools.reduce((acc, p) => acc + p.totalPending, 0);

    el("bf-kpi-workflows").textContent = String(overview.workflowCount);
    el("bf-kpi-pools").textContent = String(overview.poolCount);
    el("bf-kpi-jobs").textContent = `${totalActive} / ${totalPending}`;
    el("bf-kpi-approvals").textContent = String(approvals.length);
    el("bf-approvals-badge").textContent = String(approvals.length);

    state.workflows = workflows;
    state.pools = pools;
    state.approvals = approvals;

    renderWorkflowSelector();
    renderPools();
    renderApprovals();
    await renderSelectedWorkflowGraph();
  }

  function renderWorkflowSelector() {
    const select = el("bf-workflow-select");
    const current = state.selectedWorkflow;
    clearChildren(select);

    for (const wf of state.workflows) {
      const key = `${wf.name}@${wf.version}`;
      const opt = make("option", null, `${wf.name} (v${wf.version})`);
      opt.value = key;
      select.appendChild(opt);
    }

    if (state.workflows.length === 0) {
      state.selectedWorkflow = null;
      return;
    }

    const exists = state.workflows.some((w) => `${w.name}@${w.version}` === current);
    state.selectedWorkflow = exists ? current : `${state.workflows[0].name}@${state.workflows[0].version}`;
    select.value = state.selectedWorkflow;
  }

  async function renderSelectedWorkflowGraph() {
    const request = ++graphRequest;
    const stage = el("bf-svg-stage");
    const wf = state.workflows.find((w) => `${w.name}@${w.version}` === state.selectedWorkflow);
    if (!wf) {
      clearChildren(stage);
      stage.appendChild(make("div", "bf-empty", t("No compiled workflows declared in this service.", "此服务没有已编译的工作流。")));
      return;
    }

    el("bf-workflow-meta").textContent =
      zh ? `入口 ${wf.entry} · 架构 ${wf.stateSchema} · ${wf.nodeCount} 个节点 · 跟踪 ${wf.activeRuns.length} 次运行`
        : `Entry: ${wf.entry} · Schema: ${wf.stateSchema} · ${wf.nodeCount} nodes · ${wf.activeRuns.length} tracked runs`;

    const response = await fetch(
      `${basePath}/api/workflows/${encodeURIComponent(wf.name)}/svg?version=${wf.version}`
    );
    if (request !== graphRequest) {
      return;
    }
    if (!response.ok) {
      throw new Error(zh ? `工作流图请求失败（HTTP ${response.status}）。` : `Workflow graph request failed (HTTP ${response.status}).`);
    }
    const svgText = await response.text();
    if (request !== graphRequest) {
      return;
    }
    const parser = new DOMParser();
    const doc = parser.parseFromString(svgText, "image/svg+xml");
    const svgRoot = doc.documentElement;
    if (svgRoot.localName !== "svg" || svgRoot.namespaceURI !== "http://www.w3.org/2000/svg" ||
        doc.getElementsByTagName("parsererror").length > 0) {
      throw new Error(t("The workflow graph response is not valid SVG.", "工作流图不是有效的 SVG。"));
    }

    clearChildren(stage);
    stage.appendChild(document.importNode(svgRoot, true));

    const nodes = stage.querySelectorAll(".bf-node");
    nodes.forEach((nodeEl) => {
      const key = nodeEl.getAttribute("data-node-key");
      if (key === state.selectedNodeKey) {
        nodeEl.classList.add("bf-node-selected");
      }
      nodeEl.addEventListener("click", () => selectNode(wf, key));
      nodeEl.addEventListener("keydown", (ev) => {
        if (ev.key !== "Enter" && ev.key !== " ") return;
        ev.preventDefault();
        selectNode(wf, key);
      });
    });

    if (!state.selectedNodeKey || !wf.nodes.some((n) => n.key === state.selectedNodeKey)) {
      state.selectedNodeKey = wf.entry;
    }
    renderNodeInspector(wf, state.selectedNodeKey);
  }

  function selectNode(wf, nodeKey) {
    state.selectedNodeKey = nodeKey;
    const stage = el("bf-svg-stage");
    stage.querySelectorAll(".bf-node").forEach((n) => {
      n.classList.toggle("bf-node-selected", n.getAttribute("data-node-key") === nodeKey);
    });
    renderNodeInspector(wf, nodeKey);
  }

  function renderNodeInspector(wf, nodeKey) {
    const pane = el("bf-node-details");
    clearChildren(pane);
    const node = wf.nodes.find((n) => n.key === nodeKey);
    if (!node) {
      pane.appendChild(make("div", "bf-empty", t("Select a node to inspect its contract.", "选择节点查看契约。")));
      return;
    }

    const dl = make("dl", "bf-kv-list");
    const addRow = (label, value, mono) => {
      if (value === null || value === undefined || value === "") {
        return;
      }
      dl.appendChild(make("dt", null, label));
      dl.appendChild(make("dd", mono ? "bf-mono" : null, value));
    };

    addRow(t("Node Key", "节点标识"), node.key, true);
    addRow(t("Kind", "类型"), node.isEntry ? `${node.kind} (${t("Entry","入口")})` : node.kind, false);
    addRow(t("Topo Rank", "拓扑位置"), `${t("Layer ","层 ")}${node.rank}, ${t("Slot ","位置 ")}${node.order}`, false);
    addRow(t("State Schema", "状态架构"), node.stateSchema, true);
    addRow(t("Dispatch Job", "分派任务"), node.dispatchJob, true);
    addRow(t("Approval Grant", "审批权限"), node.approvalGrant, true);
    addRow(t("Subworkflow", "子工作流"), node.subworkflow, true);
    addRow(t("Max Iterations", "最大迭代次数"), node.maxIterations, false);
    addRow(t("Timeout", "超时"), node.timeoutSeconds ? `${node.timeoutSeconds}s` : null, false);
    addRow(t("Compensation", "补偿"), node.compensation, true);
    addRow(t("Emit Schema", "输出架构"), node.emitSchema, true);
    addRow(t("Live Counts", "实时统计"), `${t("Active ","运行中 ")}${node.activeCount} · ${t("Parked ","已暂停 ")}${node.parkedCount} · ${t("Visits ","访问 ")}${node.visitCount}`, false);
    pane.appendChild(dl);

    const edgesHeader = make("strong", null, t("Outgoing Transitions", "后续转换"));
    pane.appendChild(edgesHeader);
    if (!node.edges || node.edges.length === 0) {
      pane.appendChild(make("div", "bf-muted", t("Terminal node (no outgoing transitions).", "终止节点，无后续转换。")));
    } else {
      const ul = make("ul", "bf-mini-list");
      for (const edge of node.edges) {
        const guardSuffix = edge.guard ? ` [guard: ${edge.guard}]` : "";
        ul.appendChild(make("li", "bf-mono", `${edge.kind} (${edge.label}) -> ${edge.target}${guardSuffix}`));
      }
      pane.appendChild(ul);
    }

    const nodeRuns = (wf.activeRuns || []).filter((r) => r.currentNode === node.key);
    if (!nodeRuns.length) return;
    pane.appendChild(make("strong", null, `${t("Runs at ","运行节点 ")}${node.key} (${nodeRuns.length})`));
    const runList = make("ul", "bf-mini-list");
    for (const r of nodeRuns) {
      runList.appendChild(make("li", "bf-mono", `${r.runId} [${r.tenant}] · ${r.status}`));
    }
    pane.appendChild(runList);
  }

  function renderPools() {
    const container = el("bf-pools-container");
    clearChildren(container);

    if (state.pools.length === 0) {
      container.appendChild(make("div", "bf-empty", t("No pools declared in dispatcher manifest.", "调度器清单中没有资源池。")));
      return;
    }

    for (const pool of state.pools) {
      const block = make("div", "bf-pool-block");
      const summary = make("div", "bf-pool-summary");

      const left = make("div", "bf-brand-row");
      left.appendChild(make("strong", "bf-mono", pool.poolKey));
      left.appendChild(make("span", "bf-pill bf-pill-policy", pool.ordering));
      if (pool.hasFairnessKey) {
        left.appendChild(make("span", "bf-pill bf-pill-accent", `${t("Keyed: ","调度键 ")}${pool.fairnessBindingId}`));
      }
      if (pool.relaxedStripes) {
        left.appendChild(make("span", "bf-pill bf-pill-policy", `${pool.relaxedStripes} ${t("stripes","分区")}`));
      }

      const metrics = make("div", "bf-pool-metrics");
      metrics.appendChild(
        make(
          "span",
          null,
          `${t("Workers: ","工作线程 ")}${pool.activeWorkers}/${pool.targetConcurrency} (${t("max ","上限 ")}${pool.concurrencyCeiling})`
        )
      );
      metrics.appendChild(make("span", null, `${t("Pending: ","待处理 ")}${pool.totalPending}/${pool.pendingCapacity}`));
      metrics.appendChild(make("span", null, `${t("Per-Tenant Limit: ","各租户上限 ")}${pool.perTenantConcurrency}`));

      summary.appendChild(left);
      summary.appendChild(metrics);
      block.appendChild(summary);

      block.appendChild(poolTable(pool));
      container.appendChild(block);
    }
  }

  function poolTable(pool) {
    const table = make("table", "bf-table");
    const thead = make("thead");
    const headRow = make("tr");
    (zh ? ["租户", "调度键", "最近类别", "运行中", "待处理", "已完成", "失败"] : ["Tenant", "Fairness Key", "Last Class", "Active", "Pending", "Completed", "Failed"]).forEach((col) =>
      headRow.appendChild(make("th", null, col))
    );
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = make("tbody");
    if (!pool.slices || pool.slices.length === 0) {
      const tr = make("tr");
      const td = make("td", "bf-muted", t("Idle — trigger a burst probe or submit work to observe tenant & fairness turns.", "当前空闲。可触发流量探测或提交任务查看调度轮次。"));
      td.colSpan = 7;
      tr.appendChild(td);
      tbody.appendChild(tr);
    } else {
      for (const slice of pool.slices) {
        const tr = make("tr");
        tr.appendChild(make("td", "bf-mono", slice.tenant));
        tr.appendChild(make("td", "bf-mono", slice.fairnessKey));
        tr.appendChild(make("td", null, slice.lastWorkClass));
        tr.appendChild(make("td", null, slice.active));
        tr.appendChild(make("td", null, slice.pending));
        tr.appendChild(make("td", null, slice.completed));
        tr.appendChild(make("td", null, slice.failed));
        tbody.appendChild(tr);
      }
    }

    table.appendChild(tbody);
    return table;
  }

  function renderApprovals() {
    const list = el("bf-approvals-list");
    const existingInputs = new Map(
      Array.from(list.querySelectorAll("input[data-approval-id]"), (input) => [input.dataset.approvalId, input])
    );
    const focused = document.activeElement;
    const restoreFocus = list.contains(focused);
    clearChildren(list);

    if (state.approvals.length === 0) {
      list.appendChild(make("div", "bf-empty", t("No workflows are currently parked at an approval gate.", "当前没有待审批的工作流。")));
      return;
    }

    for (const item of state.approvals) {
      const card = make("div", "bf-approval-card");
      const top = make("div", "bf-brand-row");
      top.appendChild(make("strong", "bf-mono", `${item.workflowName}@${item.workflowVersion} · ${item.nodeKey}`));
      top.appendChild(make("span", "bf-pill bf-pill-accent", item.requiredGrant));
      card.appendChild(top);

      card.appendChild(make("div", null, item.summary));
      card.appendChild(make("div", "bf-mono bf-muted", `${t("Run: ","运行 ")}${item.runId} · ${t("Tenant: ","租户 ")}${item.tenant} · ${t("Scope: ","范围 ")}${item.scope}`));

      const actions = make("div", "bf-approval-actions");
      const reasonInput = existingInputs.get(item.approvalId) ?? make("input", "bf-input");
      reasonInput.dataset.approvalId = item.approvalId;
      reasonInput.type = "text";
      reasonInput.placeholder = t("Optional operator note…", "操作备注（可选）");

      const approveBtn = make("button", "bf-btn bf-btn-approve", t("Approve", "批准"));
      approveBtn.type = "button";
      approveBtn.addEventListener("click", () => submitDecision(item.approvalId, "Approved", reasonInput.value));

      const rejectBtn = make("button", "bf-btn bf-btn-reject", t("Reject", "拒绝"));
      rejectBtn.type = "button";
      rejectBtn.addEventListener("click", () => submitDecision(item.approvalId, "Rejected", reasonInput.value));

      actions.appendChild(reasonInput);
      actions.appendChild(approveBtn);
      actions.appendChild(rejectBtn);
      card.appendChild(actions);
      list.appendChild(card);
    }

    if (restoreFocus && list.contains(focused)) {
      focused.focus({ preventScroll: true });
    }
  }

  async function submitDecision(approvalId, decision, reason) {
    try {
      const receipt = await fetchJson(`/api/approvals/${encodeURIComponent(approvalId)}/decide`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ decision, reason }),
      });

      const banner = el("bf-receipt-banner");
      banner.textContent =
        zh ? `回执 ${receipt.receiptId} · ${localized(receipt.outcome)} · 节点 ${receipt.nodeKey} · 运行 ${receipt.runId} 已推进至 ${receipt.nextNode}`
          : `Receipt ${receipt.receiptId}: ${receipt.outcome} gate '${receipt.nodeKey}' -> advanced run '${receipt.runId}' to '${receipt.nextNode}'.`;
      banner.hidden = false;
      await refreshAll();
    } catch (err) {
      showToast(`${t("Decision failed: ","审批失败，")}${err.message}`);
    }
  }

  function connectEvents() {
    if (typeof window.EventSource !== "function") {
      return;
    }
    const source = new EventSource(`${basePath}/api/events`);
    source.addEventListener("revision", () => {
      refreshAll().catch(() => {});
    });
    window.setInterval(() => {
      if (state.approvals.some((item) => item.timeout)) {
        refreshAll().catch(() => {});
      }
    }, 30000);
  }

  el("bf-workflow-select").addEventListener("change", (ev) => {
    state.selectedWorkflow = ev.target.value;
    state.selectedNodeKey = null;
    renderSelectedWorkflowGraph().catch((err) => showToast(err.message));
  });

  el("bf-refresh-btn").addEventListener("click", () => {
    refreshAll().catch((err) => showToast(err.message));
  });

  el("bf-theme-btn").addEventListener("click", () => {
    const root = document.documentElement;
    root.dataset.theme = root.dataset.theme === "light" ? "dark" : "light";
  });

  el("bf-approvals-toggle").addEventListener("click", () => {
    const drawer = el("bf-approvals-drawer");
    drawer.hidden = !drawer.hidden;
  });

  el("bf-drawer-close").addEventListener("click", () => {
    el("bf-approvals-drawer").hidden = true;
  });

  el("bf-probe-btn").addEventListener("click", async () => {
    try {
      const res = await fetchJson("/api/commands/burst-probe", { method: "POST" });
      showToast(res.summary || t("Burst probe executed.", "突发流量探测已执行。"));
      await refreshAll();
    } catch (err) {
      showToast(zh ? `探测失败，${err.message}` : `Probe failed: ${err.message}`);
    }
  });

  function enableOperations() {
    if (document.body.dataset.operations !== "enabled") return;
    el("bf-operations").hidden = false;
    const track = el("bf-track");
    const search = el("bf-search");
    const next = el("bf-next-page");
    const badge = el("bf-job-badge");
    const stop = el("bf-stop");
    let watch;
    let timer;
    let query;
    let searchRequest;
    const collection = search.elements.namedItem("collection");
    collection.addEventListener("change", () => {
      for (const name of ["status", "origin", "sort"]) {
        search.elements.namedItem(name).disabled = collection.value === "jobs";
      }
      el("bf-result-table").hidden = true;
      next.hidden = true;
    });

    async function read(view, body, signal) {
      const response = await fetch(`${document.body.dataset.appRoot}/bifrost/v1/operations/${view}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Bifrost-Command": "1" },
        body: JSON.stringify(body),
        signal,
      });
      if (!response.ok) {
        if ([401, 403].includes(response.status)) throw new Error(t("Operations access required.", "需要运维权限。"));
        if (response.status === 400) throw new Error(t("Check the filters or start a new search.", "请检查筛选条件或重新查询。"));
        throw new Error(t("Operations data unavailable.", "无法获取运维数据。"));
      }
      return response.json();
    }

    const queue = el("bf-queue");
    const action = el("bf-action");
    const confirm = el("bf-confirm");
    const receipt = el("bf-receipt");
    const selection = el("bf-selection");
    const current = el("bf-queue-state");
    const fields = form => Object.fromEntries([...new FormData(form)].filter(([, value]) => value));
    let inspected;
    let decision;
    let inFlight;
    const labels = { Pending: "待处理", Failed: "失败", Review: "需审核", Selected: "已选中", Leased: "已领取",
      Held: "已挂起", Succeeded: "成功", Denied: "已拒绝", Skipped: "已跳过", Stale: "已过期", Unsafe: "不安全" };

    function resetDecision() {
      inFlight?.abort();
      decision = undefined;
      confirm.hidden = true;
      receipt.textContent = "";
      action.elements.label.parentElement.hidden = action.elements.action.value !== "Rename";
    }

    function showSelection(page) {
      const body = selection.querySelector("tbody");
      clearChildren(body);
      for (const item of page.items) {
        const row = make("tr");
        for (const value of [item.scope, item.workId, t(item.status, labels[item.status]), item.successor || "—"])
          row.appendChild(make("td", null, value));
        body.appendChild(row);
      }
      selection.hidden = !page.items.length;
      const count = t(`${page.total} ${page.total === 1 ? "job" : "jobs"}`, `共 ${page.total} 项任务`);
      const status = page.paused ? t("Paused", "已暂停") : t("Running", "运行中");
      current.textContent = [page.label, status, count, page.total > 100 ? t("Showing first 100", "显示前 100 项") : "",
        new Date().toLocaleString(t("en-US", "zh-CN"))].filter(Boolean).join(" · ");
    }

    function showDecision(command, mode, page) {
      if (mode === "preview") {
        decision = { ...command, confirmation: page.confirmation };
        const title = action.elements.action.selectedOptions[0].textContent;
        receipt.textContent = [t("Preview", "预览"), title, page.label, command.label, command.reason,
          t(`${page.total} selected`, `已选择 ${page.total} 项`)].filter(Boolean).join(" · ");
        confirm.hidden = false;
      } else if (mode === "confirm") {
        receipt.textContent = [t("Recorded", "已记录"), page.confirmation,
          ...["Succeeded", "Denied", "Unsafe", "Stale", "Skipped", "Pending"].map(key =>
            `${t(key, labels[key])} ${page[key === "Unsafe" ? "unsafeCount" : key.toLowerCase()]}`)].join(" · ");
      }
    }

    async function perform(command, mode) {
      inFlight?.abort();
      inFlight = new AbortController();
      const { signal } = inFlight;
      confirm.disabled = true;
      try {
        let page;
        do {
          page = await read("queue", command, signal);
          if (signal.aborted) return;
          showSelection(page);
          inspected = page;
          action.hidden = false;
          showDecision(command, mode, page);
        } while (mode === "confirm" && page.pending > 0);
        if (mode === "confirm") {
          confirm.hidden = true;
          decision = undefined;
        }
      } catch (error) {
        if (!signal.aborted) receipt.textContent = error.message;
      } finally {
        if (!signal.aborted) confirm.disabled = false;
      }
    }

    queue.addEventListener("input", () => {
      resetDecision();
      inspected = undefined;
      current.textContent = "";
      selection.hidden = action.hidden = true;
    });
    queue.addEventListener("submit", event => {
      event.preventDefault();
      resetDecision();
      perform({ ...fields(queue), action: "Status" }, "read");
    });
    action.addEventListener("input", resetDecision);
    action.addEventListener("submit", event => {
      event.preventDefault();
      if (!inspected) return;
      resetDecision();
      const { action: verb, label, reason } = fields(action);
      const target = ["Pause", "Resume", "Rename"].includes(verb) ? { environment: inspected.environment } : fields(queue);
      perform({ ...target, requestId: crypto.randomUUID(), revision: inspected.revision, reason,
        action: verb, label: verb === "Rename" ? label : undefined }, "preview");
    });
    confirm.addEventListener("click", () => {
      if (decision && !confirm.disabled) perform(decision, "confirm");
    });
    let traceRequest;
    function renderTraceVisits(trace, signal, graph, detail) {
      let focus;
      const groups = new Map();

      function visitGroup(branch) {
        let container = graph;
        let path = "";
        for (const label of branch.split(" › ")) {
          path += " › " + label;
          if (!groups.has(path)) {
            const section = make("section");
            section.appendChild(make(container === graph ? "h3" : "h4", null, label));
            container.appendChild(section);
            groups.set(path, section);
          }
          container = groups.get(path);
        }
        return container;
      }

      async function showFailure(button, visit) {
        focus = button;
        detail.textContent = [visit.role, visit.launchId || visit.invocationId].join(" · ");
        if (!visit.failed || !visit.launchId) return;
        try {
          const failure = await read("failure", { launchId: visit.launchId }, signal);
          if (focus !== button || signal.aborted) return;
          detail.textContent += "\n" + [failure.code, ...failure.causes.flatMap(c => [c.type, ...c.frames])].filter(Boolean).join("\n");
        } catch (error) {
          if (focus === button && !signal.aborted) detail.textContent += "\n" + error.message;
        }
      }

      for (const visit of trace.visits) {
        const branch = visit.branch || t("Main path", "主路径");
        const container = visitGroup(branch);
        const button = make("button", "bf-btn bf-btn-outline", [visit.node, visit.invocationId, "#" + visit.attempt,
          visit.failed ? t("Failed", "失败") : ""].filter(Boolean).join(" · "));
        button.dataset.instance = visit.launchId || visit.invocationId;
        button.dataset.failed = String(visit.failed);
        button.addEventListener("click", () => showFailure(button, visit));
        container.appendChild(button);
      }
    }

    async function openTrace(target) {
      const panel = el("bf-trace");
      panel.open = true;
      const graph = el("bf-visits");
      const warning = el("bf-mismatch");
      const detail = el("bf-failure");
      const status = el("bf-trace-state");
      traceRequest?.abort();
      traceRequest = new AbortController();
      const { signal } = traceRequest;
      clearChildren(graph);
      warning.textContent = detail.textContent = "";
      status.textContent = t("Loading…", "加载中…");
      try {
        const trace = await read("trace", target, signal);
        if (signal.aborted) return;
        status.textContent = [trace.scope, trace.runId, trace.truncated ? t("First 200 visits", "前 200 项") : ""].filter(Boolean).join(" · ");
        el("bf-find-trace").elements.scope.value = trace.scope;
        const missing = [...new Set(trace.visits.filter(x => x.missingBinding).map(x => x.role))];
        if (trace.observed && (trace.observed !== trace.expected || missing.length)) {
          warning.textContent = [t("Expected", "所需版本"), trace.expected, t("Observed", "当前版本"), trace.observed,
            missing.length ? t("Missing role", "缺少角色") : "", ...missing,
            t("Restore the pinned deployment before retrying.", "请先恢复指定版本再重试。")].filter(Boolean).join(" · ");
        }
        renderTraceVisits(trace, signal, graph, detail);
      } catch (error) {
        if (!signal.aborted) status.textContent = error.message;
      }
    }

    const traceUrl = target => {
      const link = new URL(location.href);
      link.hash = new URLSearchParams(target).toString();
      return link.href;
    };
    function followTrace() {
      const key = new URLSearchParams(location.hash.slice(1));
      if (key.get("runId")) openTrace({ runId: key.get("runId") });
      else if (key.get("scope")) openTrace({ scope: key.get("scope") });
    }
    el("bf-find-trace").addEventListener("submit", event => {
      event.preventDefault();
      const url = traceUrl(fields(event.target));
      if (url === location.href) followTrace();
      else location.href = url;
    });
    window.addEventListener("hashchange", followTrace);
    followTrace();

    const calendar = el("bf-cron");
    const save = el("bf-save");
    const feedback = el("bf-cron-state");
    let draft;
    calendar.addEventListener("input", () => {
      save.disabled = true;
      draft = null;
      feedback.textContent = "";
    });
    calendar.addEventListener("submit", event => {
      event.preventDefault();
      const {key, template, input, generation, revision, cron, timeZone} = fields(calendar);
      save.disabled = true;
      draft = null;
      if (Boolean(generation) !== Boolean(revision)) {
        feedback.textContent = t("Supply both generation and revision for an edit.", "编辑时请同时填写代次和修订号。");
        return;
      }
      draft = {key, template, input, timeZone, effectiveAt: new Date().toISOString(), requestId: crypto.randomUUID(),
        cadence: {kind: 0, cron}, weekdays: {}, exclusions: [], expected: generation ? {generation: Number(generation), revision: Number(revision)} : null};
      calendarRequest("preview", draft);
    });
    save.addEventListener("click", () => {
      if (draft && !save.disabled) calendarRequest("save", draft);
    });
    async function calendarError(response) {
      if (response.status === 422) return t("Check ", "请检查") + await response.text();
      if (response.status === 403) return t("Calendar access required.", "需要日程访问权限。");
      return t("Check the schedule, revision and template input.", "请检查日程、修订号和模板输入。");
    }

    async function calendarRequest(mode, command) {
      save.disabled = true;
      feedback.textContent = t("Checking…", "正在检查…");
      try {
        const response = await fetch(document.body.dataset.appRoot + "/bifrost/calendars", {
          method: "POST", headers: {"Content-Type":"application/json", "X-Bifrost-Calendar":mode}, body: JSON.stringify(command)
        });
        if (command !== draft) return;
        if (!response.ok) {
          const message = await calendarError(response);
          if (command !== draft) return;
          feedback.textContent = message;
          return;
        }
        if (mode === "preview") {
          const next = await response.text();
          if (command !== draft) return;
          feedback.textContent = t("Next occurrence · ", "下次执行 · ") + next;
          save.disabled = false;
        } else {
          const result = await response.json();
          if (command !== draft) return;
          calendar.elements.generation.value = result.version.generation;
          calendar.elements.revision.value = result.version.revision;
          feedback.textContent = t("Saved · ", "已保存 · ") + result.nextAt;
          draft = null;
        }
      } catch {
        if (command === draft) {
          feedback.textContent = t("Connection lost. Retry the same request.", "连接中断。请重试相同的请求。");
          save.disabled = mode !== "save";
        }
      }
    }
    function stopTracking() {
      window.clearTimeout(timer);
      watch?.abort();
      stop.hidden = true;
    }

    stop.addEventListener("click", stopTracking);
    track.addEventListener("submit", (event) => {
      event.preventDefault();
      stopTracking();
      watch = new AbortController();
      const { signal } = watch;
      const { id, pool, key } = Object.fromEntries(new FormData(track));
      stop.hidden = false;
      el("bf-job-state").hidden = false;
      el("bf-job-id").textContent = id;
      el("bf-observed").textContent = "";
      el("bf-key-counts").textContent = "";
      badge.textContent = t("Loading", "加载中");
      badge.dataset.status = "";
      async function update() {
        try {
          const [job, counts] = await Promise.all([
            read("observe", { view: "Operation", id }, signal),
            read("observe", { view: "Capacity", pool, key: key || undefined }, signal),
          ]);
          if (signal.aborted) return;
          badge.dataset.status = job.status;
          badge.textContent = localized(job.status === "Pending" ? "Queued" : job.status);
          el("bf-observed").textContent = t("Observed ", "观测时间 ") + new Date(job.observedAt).toLocaleTimeString(locale);
          el("bf-key-counts").textContent = counts.status === "Known"
            ? zh ? `${pool} / ${key || "所有键"} · 排队 ${counts.pending} · 运行中 ${counts.active} · 阻塞 ${counts.blocked}`
              : `${pool} / ${key || "All keys"} · ${counts.pending} queued · ${counts.active} running · ${counts.blocked} blocked`
            : t("Capacity unknown", "容量未知");
          if (["Pending", "Running"].includes(job.status)) timer = window.setTimeout(update, 1000);
          else stopTracking();
        } catch (error) {
          if (signal.aborted) return;
          badge.textContent = localized("Unknown");
          badge.dataset.status = "";
          el("bf-key-counts").textContent = error.message;
          stopTracking();
        }
      }
      update();
    });

    let previousRows;
    const formatTime = value => zh ? new Date(value).toLocaleString(locale) : new Date(value).toLocaleString();

    function showMatches(matches, page) {
      const fragment = document.createDocumentFragment();
      for (const run of page.runs) {
        const row = make("tr");
        for (const cell of [run.definition, run.runId, localized(run.status), [localized(run.origin), run.source].filter(Boolean).join(" / "),
            formatTime(run.startedAt), run.completedAt ? formatTime(run.completedAt) : "—",
            run.tags.join(" · ")]) {
          row.appendChild(make("td", null, cell));
        }
        if (collection.value === "runs") {
          const link = make("a", null, run.runId);
          link.href = "#runId=" + encodeURIComponent(run.runId);
          row.children[1].replaceChildren(link);
        }
        fragment.appendChild(row);
      }
      matches.replaceChildren(fragment);
    }

    async function loadPage() {
      searchRequest?.abort();
      searchRequest = new AbortController();
      const { signal } = searchRequest;
      const summary = el("bf-search-summary");
      const matches = el("bf-matches");
      next.hidden = true;
      summary.textContent = t("Loading results…", "正在加载结果…");
      try {
        const page = await read(collection.value, query, signal);
        if (signal.aborted) return;
        const fingerprint = JSON.stringify([collection.value, page.runs]);
        if (previousRows !== fingerprint) {
          showMatches(matches, page);
          previousRows = fingerprint;
        }
        el("bf-result-table").hidden = !page.runs.length;
        summary.textContent = zh
          ? `本页 ${page.runs.length} 条 · 共 ${page.total ?? "?"} 条 · 截至 ${formatTime(page.observedAt)}`
          : `${page.runs.length} results on this page · ${page.total ?? "?"} total · As of ${new Date(page.observedAt).toLocaleString()}`;
        query.cursor = page.cursor;
        next.hidden = !page.cursor;
      } catch (error) {
        if (signal.aborted) return;
        previousRows = undefined;
        clearChildren(matches);
        el("bf-result-table").hidden = true;
        summary.textContent = error.message;
      }
    }

    search.addEventListener("submit", (event) => {
      event.preventDefault();
      const { tag, collection: selected, ...filters } = Object.fromEntries(new FormData(search));
      query = { limit: 50, descending: true, includeTotal: true };
      if (tag) query.tags = [tag];
      if (selected === "jobs") query.sort = "Started";
      for (const [key, value] of Object.entries(filters)) if (value) query[key] = value;
      loadPage();
    });
    search.addEventListener("input", () => {
      searchRequest?.abort();
      next.hidden = true;
      el("bf-search-summary").textContent = t("Search to apply filters.", "搜索以应用筛选条件。");
    });
    next.addEventListener("click", loadPage);
  }

  enableOperations();

  refreshAll()
    .then(connectEvents)
    .catch((err) => showToast(`${t("Failed to load Inspector: ","加载检查器失败，")}${err.message}`));
})();
