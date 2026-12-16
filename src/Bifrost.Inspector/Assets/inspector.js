(() => {
  "use strict";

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

  async function drainRefreshes() {
    try {
      while (refreshPending) {
        refreshPending = false;
        try {
          await refreshDashboard();
        } catch (error) {
          if (!refreshPending) {
            throw error;
          }
        }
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
    el("bf-env-badge").textContent = overview.environment || "Development";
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
      stage.appendChild(make("div", "bf-empty", "No compiled workflows declared in this service."));
      return;
    }

    el("bf-workflow-meta").textContent =
      `Entry: ${wf.entry} · Schema: ${wf.stateSchema} · ${wf.nodeCount} nodes · ${wf.activeRuns.length} tracked runs`;

    const response = await fetch(
      `${basePath}/api/workflows/${encodeURIComponent(wf.name)}/svg?version=${wf.version}`
    );
    if (request !== graphRequest) {
      return;
    }
    if (!response.ok) {
      throw new Error(`Workflow graph request failed (HTTP ${response.status}).`);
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
      throw new Error("The workflow graph response is not valid SVG.");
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
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          selectNode(wf, key);
        }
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
      pane.appendChild(make("div", "bf-empty", "Select a node to inspect its contract."));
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

    addRow("Node Key", node.key, true);
    addRow("Kind", node.isEntry ? `${node.kind} (Entry)` : node.kind, false);
    addRow("Topo Rank", `Layer ${node.rank}, Slot ${node.order}`, false);
    addRow("State Schema", node.stateSchema, true);
    addRow("Dispatch Job", node.dispatchJob, true);
    addRow("Approval Grant", node.approvalGrant, true);
    addRow("Subworkflow", node.subworkflow, true);
    addRow("Max Iterations", node.maxIterations, false);
    addRow("Timeout", node.timeoutSeconds ? `${node.timeoutSeconds}s` : null, false);
    addRow("Compensation", node.compensation, true);
    addRow("Emit Schema", node.emitSchema, true);
    addRow("Live Counts", `Active ${node.activeCount} · Parked ${node.parkedCount} · Visits ${node.visitCount}`, false);
    pane.appendChild(dl);

    const edgesHeader = make("strong", null, "Outgoing Transitions");
    pane.appendChild(edgesHeader);
    if (!node.edges || node.edges.length === 0) {
      pane.appendChild(make("div", "bf-muted", "Terminal node (no outgoing transitions)."));
    } else {
      const ul = make("ul", "bf-mini-list");
      for (const edge of node.edges) {
        const guardSuffix = edge.guard ? ` [guard: ${edge.guard}]` : "";
        ul.appendChild(make("li", "bf-mono", `${edge.kind} (${edge.label}) -> ${edge.target}${guardSuffix}`));
      }
      pane.appendChild(ul);
    }

    const nodeRuns = (wf.activeRuns || []).filter((r) => r.currentNode === node.key);
    if (nodeRuns.length > 0) {
      pane.appendChild(make("strong", null, `Runs at ${node.key} (${nodeRuns.length})`));
      const runList = make("ul", "bf-mini-list");
      for (const r of nodeRuns) {
        runList.appendChild(make("li", "bf-mono", `${r.runId} [${r.tenant}] · ${r.status}`));
      }
      pane.appendChild(runList);
    }
  }

  function renderPools() {
    const container = el("bf-pools-container");
    clearChildren(container);

    if (state.pools.length === 0) {
      container.appendChild(make("div", "bf-empty", "No pools declared in dispatcher manifest."));
      return;
    }

    for (const pool of state.pools) {
      const block = make("div", "bf-pool-block");
      const summary = make("div", "bf-pool-summary");

      const left = make("div", "bf-brand-row");
      left.appendChild(make("strong", "bf-mono", pool.poolKey));
      left.appendChild(make("span", "bf-pill bf-pill-policy", pool.ordering));
      if (pool.hasFairnessKey) {
        left.appendChild(make("span", "bf-pill bf-pill-accent", `Keyed: ${pool.fairnessBindingId}`));
      }
      if (pool.relaxedStripes) {
        left.appendChild(make("span", "bf-pill bf-pill-policy", `${pool.relaxedStripes} stripes`));
      }

      const metrics = make("div", "bf-pool-metrics");
      metrics.appendChild(
        make(
          "span",
          null,
          `Workers: ${pool.activeWorkers}/${pool.targetConcurrency} (max ${pool.concurrencyCeiling})`
        )
      );
      metrics.appendChild(make("span", null, `Pending: ${pool.totalPending}/${pool.pendingCapacity}`));
      metrics.appendChild(make("span", null, `Per-Tenant Limit: ${pool.perTenantConcurrency}`));

      summary.appendChild(left);
      summary.appendChild(metrics);
      block.appendChild(summary);

      const table = make("table", "bf-table");
      const thead = make("thead");
      const headRow = make("tr");
      ["Tenant", "Fairness Key", "Last Class", "Active", "Pending", "Completed", "Failed"].forEach((col) =>
        headRow.appendChild(make("th", null, col))
      );
      thead.appendChild(headRow);
      table.appendChild(thead);

      const tbody = make("tbody");
      if (!pool.slices || pool.slices.length === 0) {
        const tr = make("tr");
        const td = make("td", "bf-muted", "Idle — trigger a burst probe or submit work to observe tenant & fairness turns.");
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
      block.appendChild(table);
      container.appendChild(block);
    }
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
      list.appendChild(make("div", "bf-empty", "No workflows are currently parked at an approval gate."));
      return;
    }

    for (const item of state.approvals) {
      const card = make("div", "bf-approval-card");
      const top = make("div", "bf-brand-row");
      top.appendChild(make("strong", "bf-mono", `${item.workflowName}@${item.workflowVersion} · ${item.nodeKey}`));
      top.appendChild(make("span", "bf-pill bf-pill-accent", item.requiredGrant));
      card.appendChild(top);

      card.appendChild(make("div", null, item.summary));
      card.appendChild(make("div", "bf-mono bf-muted", `Run: ${item.runId} · Tenant: ${item.tenant} · Scope: ${item.scope}`));

      const actions = make("div", "bf-approval-actions");
      const reasonInput = existingInputs.get(item.approvalId) ?? make("input", "bf-input");
      reasonInput.dataset.approvalId = item.approvalId;
      reasonInput.type = "text";
      reasonInput.placeholder = "Optional operator note…";

      const approveBtn = make("button", "bf-btn bf-btn-approve", "Approve");
      approveBtn.type = "button";
      approveBtn.addEventListener("click", () => submitDecision(item.approvalId, "Approved", reasonInput.value));

      const rejectBtn = make("button", "bf-btn bf-btn-reject", "Reject");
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
        `Receipt ${receipt.receiptId}: ${receipt.outcome} gate '${receipt.nodeKey}' -> advanced run '${receipt.runId}' to '${receipt.nextNode}'.`;
      banner.hidden = false;
      await refreshAll();
    } catch (err) {
      showToast(`Decision failed: ${err.message}`);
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
      showToast(res.summary || "Burst probe executed.");
      await refreshAll();
    } catch (err) {
      showToast(`Probe failed: ${err.message}`);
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
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
        signal,
      });
      if (!response.ok) {
        if ([401, 403].includes(response.status)) throw new Error("Operations access required.");
        if (response.status === 400) throw new Error("Check the filters or start a new search.");
        throw new Error("Operations data unavailable.");
      }
      return response.json();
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
      badge.textContent = "Loading";
      badge.dataset.status = "";
      async function update() {
        try {
          const [job, counts] = await Promise.all([
            read("observe", { view: "Operation", id }, signal),
            read("observe", { view: "Capacity", pool, key: key || undefined }, signal),
          ]);
          if (signal.aborted) return;
          badge.dataset.status = job.status;
          badge.textContent = job.status === "Pending" ? "Queued" : job.status;
          el("bf-observed").textContent = `Observed ${new Date(job.observedAt).toLocaleTimeString()}`;
          el("bf-key-counts").textContent = counts.status === "Known"
            ? `${pool} / ${key || "All keys"} · ${counts.pending} queued · ${counts.active} running · ${counts.blocked} blocked`
            : "Capacity unknown";
          if (["Pending", "Running"].includes(job.status)) timer = window.setTimeout(update, 1000);
          else stopTracking();
        } catch (error) {
          if (signal.aborted) return;
          badge.textContent = "Unknown";
          badge.dataset.status = "";
          el("bf-key-counts").textContent = error.message;
          stopTracking();
        }
      }
      update();
    });

    async function loadPage() {
      searchRequest?.abort();
      searchRequest = new AbortController();
      const { signal } = searchRequest;
      const summary = el("bf-search-summary");
      const matches = el("bf-matches");
      next.hidden = true;
      summary.textContent = "Loading results…";
      try {
        const page = await read(collection.value, query, signal);
        if (signal.aborted) return;
        clearChildren(matches);
        for (const run of page.runs) {
          const row = make("tr");
          for (const cell of [run.definition, run.runId, run.status, [run.origin, run.source].filter(Boolean).join(" / "),
              new Date(run.startedAt).toLocaleString(), run.completedAt ? new Date(run.completedAt).toLocaleString() : "—",
              run.tags.join(" · ")]) {
            row.appendChild(make("td", null, cell));
          }
          matches.appendChild(row);
        }
        el("bf-result-table").hidden = !page.runs.length;
        summary.textContent = `${page.runs.length} results on this page · As of ${new Date(page.observedAt).toLocaleString()}`;
        query.cursor = page.cursor;
        next.hidden = !page.cursor;
      } catch (error) {
        if (signal.aborted) return;
        clearChildren(matches);
        el("bf-result-table").hidden = true;
        summary.textContent = error.message;
      }
    }

    search.addEventListener("submit", (event) => {
      event.preventDefault();
      const { tag, collection: selected, ...filters } = Object.fromEntries(new FormData(search));
      query = { limit: 50, descending: true };
      if (tag) query.tags = [tag];
      if (selected === "jobs") query.sort = "Started";
      for (const [key, value] of Object.entries(filters)) if (value) query[key] = value;
      loadPage();
    });
    search.addEventListener("input", () => {
      searchRequest?.abort();
      next.hidden = true;
      el("bf-search-summary").textContent = "Search to apply filters.";
    });
    next.addEventListener("click", loadPage);
  }

  enableOperations();

  refreshAll()
    .then(connectEvents)
    .catch((err) => showToast(`Failed to load Inspector: ${err.message}`));
})();
