(() => {
  const SCHEMA_TYPES = {
    jobs: {
      id: "TEXT PK", workflow_id: "TEXT", queue: "TEXT", name: "TEXT", payload: "JSON",
      state: "TEXT", priority: "INT", attempts: "INT", max_attempts: "INT", run_at: "ISO8601",
      lease_owner: "TEXT", lease_expires_at: "ISO8601", lease_token: "INT", idempotency_key: "TEXT UNIQUE",
      required_capabilities: "JSON[]", timeout_seconds: "INT", result: "JSON", last_error: "TEXT",
      created_at: "ISO8601", updated_at: "ISO8601", finished_at: "ISO8601"
    },
    job_dependencies: {
      workflow_id: "TEXT", parent_job_id: "TEXT FK", child_job_id: "TEXT FK"
    },
    workers: {
      worker_id: "TEXT PK", capabilities: "JSON[]", current_concurrency: "INT",
      max_concurrency: "INT", last_heartbeat: "ISO8601", status: "TEXT", started_at: "ISO8601"
    },
    job_events: {
      event_id: "INT PK", job_id: "TEXT FK", event_type: "TEXT", worker_id: "TEXT",
      details: "JSON", created_at: "ISO8601"
    }
  };

  const KIND_COLORS = {
    call: "#38bdf8",
    loop: "#a78bfa",
    branch: "#f59e0b",
    sql: "#22c55e",
    thread: "#2dd4bf"
  };

  const STATE_COLORS = {
    QUEUED: "#94a3b8",
    RUNNING: "#f59e0b",
    SUCCEEDED: "#22c55e",
    RETRY_WAIT: "#a78bfa",
    DEAD_LETTERED: "#ef4444",
    CANCELLED: "#64748b",
    FAILED: "#ef4444"
  };

  const state = {
    runtimeMode: "server", // "server" | "pyodide"
    pyodide: null,
    presets: [],
    activePresetId: null,
    trace: null,
    stepIdx: 0,
    playing: false,
    playTimer: null,
    dbTab: "jobs",
    sandboxConfig: null
  };

  const el = (id) => document.getElementById(id);

  function esc(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatUs(us) {
    if (us >= 1000) return `${(us / 1000).toFixed(2)} ms`;
    return `${Number(us).toFixed(1)} µs`;
  }

  function showLoading(msg) {
    el("loading-text").textContent = msg;
    el("loading-overlay").classList.remove("hidden");
  }

  function hideLoading() {
    el("loading-overlay").classList.add("hidden");
  }

  // --- Runtime Bridge (Native Python HTTP server or In-Browser Pyodide) ---

  async function loadScript(src) {
    return new Promise((resolve, reject) => {
      const s = document.createElement("script");
      s.src = src;
      s.onload = resolve;
      s.onerror = () => reject(new Error(`Failed to load ${src}`));
      document.head.appendChild(s);
    });
  }

  async function initPyodideRuntime() {
    showLoading("Loading in-browser Python (Pyodide + SQLite)...");
    await loadScript("https://cdn.jsdelivr.net/pyodide/v0.27.4/full/pyodide.js");
    const pyodide = await globalThis.loadPyodide();
    await pyodide.loadPackage("sqlite3");

    const files = [
      "jobledger/__init__.py",
      "jobledger/models.py",
      "jobledger/tracer.py",
      "jobledger/store.py",
      "jobledger/worker.py",
      "jobledger/coordinator.py",
      "jobledger/workflow.py",
      "visualizer/__init__.py",
      "visualizer/scenarios.py"
    ];

    pyodide.FS.mkdirTree("jobledger");
    pyodide.FS.mkdirTree("visualizer");

    for (const rel of files) {
      const resp = await fetch(`./py/${rel}`);
      if (!resp.ok) throw new Error(`Missing bundled Python file: ./py/${rel}`);
      const txt = await resp.text();
      pyodide.FS.writeFile(rel, txt);
    }

    await pyodide.runPythonAsync(`
import sys, json
if "." not in sys.path:
    sys.path.insert(0, ".")
from visualizer.scenarios import get_presets_metadata, run_preset, run_custom
    `);

    state.pyodide = pyodide;
    state.runtimeMode = "pyodide";
    const badge = el("runtime-badge");
    badge.textContent = "Pyodide WASM (In-Browser Python)";
    badge.className = "pill pill-violet";
  }

  async function detectRuntime() {
    try {
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), 900);
      const res = await fetch("/api/health", { signal: ctrl.signal });
      clearTimeout(t);
      if (res.ok) {
        const info = await res.json();
        state.runtimeMode = "server";
        const badge = el("runtime-badge");
        badge.textContent = `Native ${info.runtime}`;
        badge.className = "pill pill-green";
        return;
      }
    } catch (_) {
      // Static hosting without Python backend -> fall back to Pyodide
    }
    await initPyodideRuntime();
  }

  async function apiGetPresets() {
    if (state.runtimeMode === "server") {
      const r = await fetch("/api/presets");
      const data = await r.json();
      return data.presets;
    }
    const raw = state.pyodide.runPython("json.dumps(get_presets_metadata())");
    return JSON.parse(raw);
  }

  async function apiRunPreset(presetId) {
    if (state.runtimeMode === "server") {
      const r = await fetch("/api/run-preset", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ preset_id: presetId })
      });
      if (!r.ok) throw new Error((await r.json()).error || "Run failed");
      return r.json();
    }
    state.pyodide.globals.set("_preset_id", presetId);
    const raw = state.pyodide.runPython("json.dumps(run_preset(_preset_id))");
    return JSON.parse(raw);
  }

  async function apiRunCustom(config) {
    if (state.runtimeMode === "server") {
      const r = await fetch("/api/run-custom", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ config })
      });
      if (!r.ok) throw new Error((await r.json()).error || "Custom run failed");
      return r.json();
    }
    state.pyodide.globals.set("_cfg_json", JSON.stringify(config));
    const raw = state.pyodide.runPython("json.dumps(run_custom(json.loads(_cfg_json)))");
    return JSON.parse(raw);
  }

  // --- Presets UI ---

  function renderPresets() {
    const container = el("preset-list");
    container.innerHTML = "";
    const grouped = new Map();
    for (const p of state.presets) {
      if (!grouped.has(p.category)) grouped.set(p.category, []);
      grouped.get(p.category).push(p);
    }

    for (const [cat, items] of grouped.entries()) {
      const catEl = document.createElement("div");
      catEl.className = "preset-cat";
      catEl.textContent = cat;
      container.appendChild(catEl);

      for (const p of items) {
        const card = document.createElement("button");
        card.className = `preset-card${state.activePresetId === p.id ? " active" : ""}`;
        card.dataset.presetId = p.id;
        card.innerHTML = `
          <div class="preset-card-title">${esc(p.title)}</div>
          <div class="preset-card-desc">${esc(p.summary)}</div>
          <div class="preset-tags">${p.tags.map((t) => `<span class="tag-chip">${esc(t)}</span>`).join("")}</div>
        `;
        card.addEventListener("click", () => selectAndRunPreset(p.id));
        container.appendChild(card);
      }
    }
  }

  function showPresetBrief(preset) {
    const brief = el("scenario-brief");
    if (!preset) {
      brief.classList.add("hidden");
      return;
    }
    brief.classList.remove("hidden");
    el("brief-title").textContent = preset.title;
    el("brief-tags").innerHTML = preset.tags.map((t) => `<span class="tag-chip">${esc(t)}</span>`).join(" ");
    el("brief-why").textContent = preset.why_it_matters;
    el("brief-paths").innerHTML = preset.code_paths.map((cp) => `<span class="path-chip">${esc(cp)}</span>`).join("");
  }

  async function selectAndRunPreset(presetId) {
    const preset = state.presets.find((p) => p.id === presetId);
    if (!preset) return;
    stopPlayback();
    state.activePresetId = presetId;
    renderPresets();
    loadSandboxConfig(JSON.parse(JSON.stringify(preset.sandbox_config)));
    showPresetBrief(preset);
    showLoading(`Executing "${preset.title}"...`);
    try {
      const trace = await apiRunPreset(presetId);
      loadTrace(trace);
    } catch (err) {
      alert(`Error running preset: ${err.message}`);
    } finally {
      hideLoading();
    }
  }

  // --- Custom Sandbox Builder ---

  function setSandboxMode(mode) {
    state.sandboxConfig.mode = mode;
    if (mode === "dag" && state.sandboxConfig.tasks.length === 0) {
      state.sandboxConfig.tasks = [
        { task_id: "fetch", name: "fetch_step", priority: 0, max_attempts: 3, required_capabilities: [], behavior: "succeed", payload: { work_ms: 5 } },
        { task_id: "process", name: "process_step", priority: 0, max_attempts: 3, required_capabilities: [], behavior: "succeed", payload: { work_ms: 5 } }
      ];
      state.sandboxConfig.dependencies = [["fetch", "process"]];
      renderSandboxDag();
    } else if (mode === "jobs" && state.sandboxConfig.jobs.length === 0) {
      state.sandboxConfig.jobs = [
        { id: "custom-job-1", name: "custom_task", queue: "default", priority: 0, max_attempts: 3, delay_ms: 0, required_capabilities: [], behavior: "succeed", payload: { work_ms: 5 } }
      ];
      renderSandboxJobs();
    }
    el("mode-jobs-btn").classList.toggle("active", mode === "jobs");
    el("mode-dag-btn").classList.toggle("active", mode === "dag");
    el("sandbox-jobs-section").classList.toggle("hidden", mode !== "jobs");
    el("sandbox-dag-section").classList.toggle("hidden", mode !== "dag");
    syncRawJsonFromConfig();
  }

  function loadSandboxConfig(cfg) {
    state.sandboxConfig = cfg;
    const w = cfg.worker || {};
    el("cfg-worker-id").value = w.worker_id ?? "custom-worker";
    el("cfg-worker-caps").value = (w.capabilities || ["default"]).join(", ");
    el("cfg-max-conc").value = w.max_concurrency ?? 2;
    el("cfg-lease-sec").value = w.lease_duration_seconds ?? 15;
    el("cfg-hb-sec").value = w.heartbeat_interval_seconds ?? 4;
    el("cfg-sweep-sec").value = cfg.coordinator_sweep_interval ?? 0.05;
    el("cfg-wf-id").value = cfg.workflow_id || "";

    if (!cfg.jobs) cfg.jobs = [];
    if (!cfg.tasks) cfg.tasks = [];
    if (!cfg.dependencies) cfg.dependencies = [];

    renderSandboxJobs();
    renderSandboxDag();
    setSandboxMode(cfg.mode || "jobs");
  }

  function readWorkerInputsIntoConfig() {
    const cfg = state.sandboxConfig;
    cfg.worker = {
      worker_id: el("cfg-worker-id").value.trim() || "custom-worker",
      capabilities: el("cfg-worker-caps").value.split(",").map((s) => s.trim()).filter(Boolean),
      max_concurrency: Math.max(1, Number(el("cfg-max-conc").value || 2)),
      lease_duration_seconds: Math.max(0.05, Number(el("cfg-lease-sec").value || 15)),
      heartbeat_interval_seconds: Math.max(0.05, Number(el("cfg-hb-sec").value || 4)),
      poll_interval_seconds: cfg.worker?.poll_interval_seconds ?? 0.02
    };
    cfg.coordinator_sweep_interval = Math.max(0.01, Number(el("cfg-sweep-sec").value || 0.05));
    cfg.workflow_id = el("cfg-wf-id").value.trim() || null;
  }

  function syncRawJsonFromConfig() {
    readWorkerInputsIntoConfig();
    el("raw-json-editor").value = JSON.stringify(state.sandboxConfig, null, 2);
  }

  const BEHAVIOR_OPTIONS = [
    ["succeed", "succeed"],
    ["transient_fail", "transient_fail"],
    ["permanent_fail", "permanent_fail (ValueError)"],
    ["type_error", "permanent_fail (TypeError)"],
    ["key_error", "permanent_fail (KeyError)"],
    ["stall_past_lease", "stall_past_lease"],
    ["missing_handler", "missing_handler"],
    ["cancel_queued", "cancel_queued"]
  ];

  function renderSandboxJobs() {
    const list = el("sandbox-jobs-list");
    list.innerHTML = "";
    state.sandboxConfig.jobs.forEach((job, idx) => {
      const card = document.createElement("div");
      card.className = "item-card";
      card.innerHTML = `
        <div class="item-card-head">
          <span class="mono">${esc(job.id)}</span>
          <button class="btn-ghost-sm" data-rm-job="${idx}">Remove</button>
        </div>
        <div class="grid-2">
          <label>Job ID <input type="text" data-jf="id" data-ji="${idx}" value="${esc(job.id)}" /></label>
          <label>Name <input type="text" data-jf="name" data-ji="${idx}" value="${esc(job.name)}" /></label>
          <label>Priority <input type="number" data-jf="priority" data-ji="${idx}" value="${job.priority ?? 0}" /></label>
          <label>Max Attempts <input type="number" min="1" data-jf="max_attempts" data-ji="${idx}" value="${job.max_attempts ?? 3}" /></label>
          <label>Delay (ms) <input type="number" min="0" data-jf="delay_ms" data-ji="${idx}" value="${job.delay_ms ?? 0}" /></label>
          <label>Behavior
            <select data-jf="behavior" data-ji="${idx}">
              ${BEHAVIOR_OPTIONS.map(([v, l]) => `<option value="${v}" ${job.behavior === v ? "selected" : ""}>${l}</option>`).join("")}
            </select>
          </label>
          <label>Capabilities (csv) <input type="text" data-jf="required_capabilities" data-ji="${idx}" value="${esc((job.required_capabilities || []).join(", "))}" /></label>
          <label>Idempotency Key <input type="text" data-jf="idempotency_key" data-ji="${idx}" value="${esc(job.idempotency_key || "")}" /></label>
        </div>
        <label>Payload (JSON)
          <input type="text" class="mono" data-jf="payload" data-ji="${idx}" value="${esc(JSON.stringify(job.payload || {}))}" />
        </label>
      `;
      list.appendChild(card);
    });

    list.querySelectorAll("[data-rm-job]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.sandboxConfig.jobs.splice(Number(btn.dataset.rmJob), 1);
        renderSandboxJobs();
        syncRawJsonFromConfig();
      });
    });

    list.querySelectorAll("[data-jf]").forEach((inp) => {
      inp.addEventListener("change", () => {
        const i = Number(inp.dataset.ji);
        const f = inp.dataset.jf;
        const job = state.sandboxConfig.jobs[i];
        if (!job) return;
        if (f === "priority" || f === "max_attempts" || f === "delay_ms") {
          job[f] = Number(inp.value);
        } else if (f === "required_capabilities") {
          job[f] = inp.value.split(",").map((s) => s.trim()).filter(Boolean);
        } else if (f === "payload") {
          try { job[f] = JSON.parse(inp.value || "{}"); } catch (_) { alert("Invalid JSON in job payload"); }
        } else if (f === "idempotency_key") {
          job[f] = inp.value.trim() || null;
        } else {
          job[f] = inp.value;
        }
        syncRawJsonFromConfig();
      });
    });
  }

  function renderSandboxDag() {
    const tList = el("sandbox-tasks-list");
    tList.innerHTML = "";
    state.sandboxConfig.tasks.forEach((task, idx) => {
      const card = document.createElement("div");
      card.className = "item-card";
      card.innerHTML = `
        <div class="item-card-head">
          <span class="mono">${esc(task.task_id)}</span>
          <button class="btn-ghost-sm" data-rm-task="${idx}">Remove</button>
        </div>
        <div class="grid-2">
          <label>Task ID <input type="text" data-tf="task_id" data-ti="${idx}" value="${esc(task.task_id)}" /></label>
          <label>Name <input type="text" data-tf="name" data-ti="${idx}" value="${esc(task.name)}" /></label>
          <label>Max Attempts <input type="number" min="1" data-tf="max_attempts" data-ti="${idx}" value="${task.max_attempts ?? 3}" /></label>
          <label>Behavior
            <select data-tf="behavior" data-ti="${idx}">
              ${BEHAVIOR_OPTIONS.slice(0, 7).map(([v, l]) => `<option value="${v}" ${task.behavior === v ? "selected" : ""}>${l}</option>`).join("")}
            </select>
          </label>
        </div>
      `;
      tList.appendChild(card);
    });

    tList.querySelectorAll("[data-rm-task]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.sandboxConfig.tasks.splice(Number(btn.dataset.rmTask), 1);
        renderSandboxDag();
        syncRawJsonFromConfig();
      });
    });

    tList.querySelectorAll("[data-tf]").forEach((inp) => {
      inp.addEventListener("change", () => {
        const i = Number(inp.dataset.ti);
        const f = inp.dataset.tf;
        const task = state.sandboxConfig.tasks[i];
        if (!task) return;
        task[f] = f === "max_attempts" ? Number(inp.value) : inp.value;
        syncRawJsonFromConfig();
      });
    });

    const eList = el("sandbox-edges-list");
    eList.innerHTML = "";
    state.sandboxConfig.dependencies.forEach((pair, idx) => {
      const row = document.createElement("div");
      row.className = "item-card";
      row.innerHTML = `
        <div class="grid-2">
          <label>Parent <input type="text" data-ef="0" data-ei="${idx}" value="${esc(pair[0])}" /></label>
          <label>Child <input type="text" data-ef="1" data-ei="${idx}" value="${esc(pair[1])}" /></label>
        </div>
        <button class="btn-ghost-sm" data-rm-edge="${idx}">Remove Edge</button>
      `;
      eList.appendChild(row);
    });

    eList.querySelectorAll("[data-rm-edge]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.sandboxConfig.dependencies.splice(Number(btn.dataset.rmEdge), 1);
        renderSandboxDag();
        syncRawJsonFromConfig();
      });
    });

    eList.querySelectorAll("[data-ef]").forEach((inp) => {
      inp.addEventListener("change", () => {
        const i = Number(inp.dataset.ei);
        const pos = Number(inp.dataset.ef);
        state.sandboxConfig.dependencies[i][pos] = inp.value.trim();
        syncRawJsonFromConfig();
      });
    });
  }

  async function runCustomSandbox() {
    stopPlayback();
    let cfg;
    if (el("raw-json-toggle").checked) {
      try {
        cfg = JSON.parse(el("raw-json-editor").value);
      } catch (e) {
        alert(`Invalid JSON: ${e.message}`);
        return;
      }
    } else {
      readWorkerInputsIntoConfig();
      cfg = state.sandboxConfig;
    }

    state.activePresetId = null;
    renderPresets();
    showPresetBrief(null);
    showLoading("Running custom configuration on real JobLedger...");
    try {
      const trace = await apiRunCustom(cfg);
      loadTrace(trace);
    } catch (err) {
      alert(`Custom run error: ${err.message}`);
    } finally {
      hideLoading();
    }
  }

  // --- Trace Loading & Scrubber ---

  function loadTrace(trace) {
    state.trace = trace;
    state.stepIdx = 0;

    const slider = el("step-slider");
    const maxStep = Math.max(0, trace.events.length - 1);
    slider.min = "0";
    slider.max = String(maxStep);
    slider.value = "0";

    // Populate thread filter
    const threads = Array.from(new Set(trace.events.map((e) => e.thread_name)));
    const threadSel = el("filter-thread");
    threadSel.innerHTML = `<option value="all">All threads (${threads.length})</option>` +
      threads.map((t) => `<option value="${esc(t)}">${esc(t)}</option>`).join("");

    // Render tick strip markers
    const strip = el("tick-strip");
    strip.innerHTML = "";
    if (trace.events.length > 1) {
      trace.events.forEach((ev, idx) => {
        if (ev.error || ev.state_diff || (ev.branch_info && !ev.branch_info.taken)) {
          const tick = document.createElement("div");
          tick.className = "tick-mark";
          tick.style.left = `${(idx / maxStep) * 100}%`;
          tick.style.background = ev.error ? "#ef4444" : ev.state_diff ? "#22c55e" : "#f59e0b";
          strip.appendChild(tick);
        }
      });
    }

    // Render summary pills
    const sum = trace.summary || {};
    const pills = [];
    pills.push(`<span class="pill pill-blue">${trace.total_steps} steps</span>`);
    pills.push(`<span class="pill pill-muted">${formatUs(trace.total_duration_us)}</span>`);
    const sc = sum.state_counts || {};
    for (const [st, cnt] of Object.entries(sc)) {
      const cls = st === "SUCCEEDED" ? "pill-green" : st === "DEAD_LETTERED" ? "pill-red" : st === "RETRY_WAIT" ? "pill-violet" : "pill-amber";
      pills.push(`<span class="pill ${cls}">${esc(st)}: ${cnt}</span>`);
    }
    if (sum.validation_error) {
      pills.push(`<span class="pill pill-red">Validation Rejected</span>`);
    }
    el("summary-pills").innerHTML = pills.join("");

    renderWaterfall();
    goToStep(0);
  }

  function goToStep(idx, scrollIntoView = true) {
    if (!state.trace || !state.trace.events.length) return;
    const maxIdx = state.trace.events.length - 1;
    state.stepIdx = Math.max(0, Math.min(maxIdx, idx));
    el("step-slider").value = String(state.stepIdx);

    const ev = state.trace.events[state.stepIdx];
    el("step-counter").textContent = `Step ${state.stepIdx + 1} / ${state.trace.events.length}`;
    el("step-time").textContent = `T+${formatUs(ev.start_ns / 1000)}`;
    el("step-duration").textContent = `Δ ${formatUs(ev.duration_us)}`;

    document.querySelectorAll(".wf-row.active").forEach((r) => r.classList.remove("active"));
    const activeRow = document.querySelector(`.wf-row[data-seq="${ev.seq}"]`);
    if (activeRow) {
      activeRow.classList.add("active");
      if (scrollIntoView) activeRow.scrollIntoView({ block: "nearest" });
    }

    renderInspector(ev);
    renderDbPanel(ev);
  }

  function stopPlayback() {
    state.playing = false;
    if (state.playTimer) {
      clearInterval(state.playTimer);
      state.playTimer = null;
    }
    el("btn-play").textContent = "Play";
  }

  function togglePlayback() {
    if (!state.trace || !state.trace.events.length) return;
    if (state.playing) {
      stopPlayback();
      return;
    }
    if (state.stepIdx >= state.trace.events.length - 1) {
      goToStep(0);
    }
    state.playing = true;
    el("btn-play").textContent = "Pause";
    const interval = Number(el("play-speed").value || 220);
    state.playTimer = setInterval(() => {
      if (state.stepIdx >= state.trace.events.length - 1) {
        stopPlayback();
        return;
      }
      goToStep(state.stepIdx + 1);
    }, interval);
  }

  // --- Waterfall ---

  function renderWaterfall() {
    const list = el("waterfall-list");
    list.innerHTML = "";
    if (!state.trace) return;

    const search = el("filter-search").value.trim().toLowerCase();
    const kindFilter = el("filter-kind").value;
    const threadFilter = el("filter-thread").value;
    const totalNs = Math.max(1, ...state.trace.events.map((e) => e.end_ns));

    const frag = document.createDocumentFragment();
    for (const ev of state.trace.events) {
      if (kindFilter !== "all" && ev.kind !== kindFilter) continue;
      if (threadFilter !== "all" && ev.thread_name !== threadFilter) continue;
      if (search) {
        const hay = `${ev.component} ${ev.label} ${ev.sql_op?.sql || ""} ${ev.error || ""}`.toLowerCase();
        if (!hay.includes(search)) continue;
      }

      const row = document.createElement("div");
      row.className = `wf-row${ev.seq === state.stepIdx ? " active" : ""}${ev.error ? " has-error" : ""}`;
      row.dataset.seq = String(ev.seq);

      const leftPct = (ev.start_ns / totalNs) * 100;
      const widthPct = Math.max(0.8, ((ev.end_ns - ev.start_ns) / totalNs) * 100);
      const indents = Array.from({ length: Math.min(ev.depth, 8) }, () => `<span class="wf-indent"></span>`).join("");

      row.innerHTML = `
        <span class="wf-seq">#${String(ev.seq + 1).padStart(3, "0")}</span>
        <div class="wf-main">
          ${indents}
          <span class="kind-badge kind-${esc(ev.kind)}">${esc(ev.kind)}</span>
          <span class="thread-chip" title="${esc(ev.thread_name)}">${esc(ev.thread_name)}</span>
          <span class="wf-label" title="${esc(ev.label)}">${esc(ev.label)}</span>
        </div>
        <div class="wf-bar-track">
          <div class="wf-bar-fill" style="left:${leftPct.toFixed(2)}%; width:${widthPct.toFixed(2)}%; background:${KIND_COLORS[ev.kind] || "#38bdf8"};"></div>
        </div>
        <span class="wf-dur">${ev.duration_us > 0 ? formatUs(ev.duration_us) : "·"}</span>
      `;
      row.addEventListener("click", () => {
        stopPlayback();
        goToStep(ev.seq, false);
      });
      frag.appendChild(row);
    }
    list.appendChild(frag);
  }

  // --- Step Inspector ---

  function formatTypedValue(info) {
    if (!info) return `<span class="muted">null</span>`;
    const valStr = typeof info.value === "string" ? info.value : JSON.stringify(info.value, null, 2);
    if (valStr && valStr.length > 65) {
      return `<pre class="code-block">${esc(valStr)}</pre>`;
    }
    return `<span class="mono">${esc(valStr)}</span>`;
  }

  function renderInspector(ev) {
    const badge = el("inspector-badge");
    badge.textContent = `${ev.kind.toUpperCase()} · ${ev.module}`;
    badge.className = ev.error ? "pill pill-red" : "pill pill-blue";

    const parts = [];

    parts.push(`
      <div class="insp-card">
        <div class="insp-card-title">Execution Frame</div>
        <div class="kv-grid">
          <div><div class="kv-key">Component</div><div class="mono">${esc(ev.component)}</div></div>
          <div><div class="kv-key">Thread</div><div class="mono">${esc(ev.thread_name)}</div></div>
          <div><div class="kv-key">Start -> End</div><div class="mono">${formatUs(ev.start_ns / 1000)} -> ${formatUs(ev.end_ns / 1000)}</div></div>
          <div><div class="kv-key">Latency / Duration</div><div class="mono accent">${formatUs(ev.duration_us)}</div></div>
        </div>
        ${ev.error ? `<pre class="code-block" style="margin-top:8px;border-color:#ef4444;color:#fca5a5;">${esc(ev.error)}</pre>` : ""}
      </div>
    `);

    if (ev.branch_info) {
      const taken = Boolean(ev.branch_info.taken);
      parts.push(`
        <div class="insp-card">
          <div class="insp-card-title">Branch Condition Evaluated</div>
          <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;">
            <code class="mono">${esc(ev.branch_info.condition)}</code>
            <span class="pill ${taken ? "pill-green" : "pill-amber"}">${taken ? "TRUE" : "FALSE"}</span>
          </div>
        </div>
      `);
    }

    if (ev.sql_op) {
      const s = ev.sql_op;
      const paramRows = (s.params_typed || []).map((pt, i) => `
        <tr>
          <td class="mono">$${i + 1}</td>
          <td><span class="type-badge">${esc(pt.type)}</span></td>
          <td class="mono muted">${pt.size !== null ? `${pt.size} ${pt.size_unit}` : "—"}</td>
          <td>${formatTypedValue(pt)}</td>
        </tr>
      `).join("");

      parts.push(`
        <div class="insp-card">
          <div class="insp-card-title">SQL Operation (${esc(s.op_type)} · ${esc(s.table)} · ${formatUs(s.duration_us)})</div>
          <pre class="code-block">${esc(s.sql)}</pre>
          <div style="margin-top:6px;font-size:11px;" class="muted">Affected / Returned Rows: <strong class="mono" style="color:var(--text);">${s.rowcount}</strong></div>
          ${paramRows ? `
            <table class="var-table" style="margin-top:6px;">
              <thead><tr><th>Param</th><th>Type</th><th>Size</th><th>Value</th></tr></thead>
              <tbody>${paramRows}</tbody>
            </table>
          ` : ""}
        </div>
      `);
    }

    if (ev.state_diff && Object.keys(ev.state_diff).length > 0) {
      const diffBlocks = [];
      for (const [table, d] of Object.entries(ev.state_diff)) {
        for (const ins of d.inserted) {
          diffBlocks.push(`<div><span class="pill pill-green">INSERT ${esc(table)}</span> <pre class="code-block" style="margin-top:4px;">${esc(JSON.stringify(ins, null, 2))}</pre></div>`);
        }
        for (const upd of d.updated) {
          const fields = Object.entries(upd.changed_fields).map(([col, ch]) => `
            <tr>
              <td class="mono">${esc(col)}</td>
              <td><span class="diff-old mono">${esc(JSON.stringify(ch.before))}</span></td>
              <td><span class="diff-new mono">${esc(JSON.stringify(ch.after))}</span></td>
            </tr>
          `).join("");
          diffBlocks.push(`
            <div>
              <div style="margin-bottom:4px;"><span class="pill pill-amber">UPDATE ${esc(table)} (${esc(upd.key)})</span></div>
              <table class="var-table"><thead><tr><th>Column</th><th>Before</th><th>After</th></tr></thead><tbody>${fields}</tbody></table>
            </div>
          `);
        }
      }
      parts.push(`
        <div class="insp-card">
          <div class="insp-card-title">State Mutations &amp; Diffs</div>
          <div style="display:flex;flex-direction:column;gap:8px;">${diffBlocks.join("")}</div>
        </div>
      `);
    }

    const varEntries = Object.entries(ev.variables || {});
    if (varEntries.length || ev.return_value) {
      const rows = varEntries.map(([k, v]) => `
        <tr>
          <td class="mono">${esc(k)}</td>
          <td><span class="type-badge">${esc(v.type)}</span></td>
          <td class="mono muted">${v.size !== null ? `${v.size} ${v.size_unit}` : "—"}</td>
          <td>${formatTypedValue(v)}</td>
        </tr>
      `);
      if (ev.return_value) {
        const rv = ev.return_value;
        rows.push(`
          <tr>
            <td class="mono accent">return</td>
            <td><span class="type-badge">${esc(rv.type)}</span></td>
            <td class="mono muted">${rv.size !== null ? `${rv.size} ${rv.size_unit}` : "—"}</td>
            <td>${formatTypedValue(rv)}</td>
          </tr>
        `);
      }
      parts.push(`
        <div class="insp-card">
          <div class="insp-card-title">Live Variables &amp; Runtime Types</div>
          <table class="var-table">
            <thead><tr><th>Variable</th><th>Type</th><th>Size</th><th>Value</th></tr></thead>
            <tbody>${rows.join("")}</tbody>
          </table>
        </div>
      `);
    }

    el("step-inspector").innerHTML = parts.join("");
  }

  // --- Database Time-Travel & Live DAG Topology ---

  function renderDbPanel(ev) {
    if (!state.trace) return;
    const dbState = state.trace.db_states[ev.db_state_idx] || { jobs: [], job_dependencies: [], workers: [], job_events: [] };
    el("db-state-label").textContent = `DB Snapshot #${ev.db_state_idx} (at Step #${ev.seq + 1})`;

    for (const t of ["jobs", "job_dependencies", "workers", "job_events"]) {
      const cntEl = el(`cnt-${t}`);
      if (cntEl) cntEl.textContent = String((dbState[t] || []).length);
    }

    const content = el("db-content");
    if (state.dbTab === "topology") {
      content.innerHTML = renderTopologySvg(dbState);
      return;
    }

    const table = state.dbTab;
    const rows = dbState[table] || [];
    const schema = SCHEMA_TYPES[table];
    const cols = Object.keys(schema);

    const diffForTable = ev.state_diff ? ev.state_diff[table] : null;
    const insertedSet = new Set((diffForTable?.inserted || []).map((r) => rowKey(table, r)));
    const updatedMap = new Map((diffForTable?.updated || []).map((u) => [u.key, u.changed_fields]));

    if (!rows.length) {
      content.innerHTML = `<div style="padding:14px;" class="muted">Table <code class="mono">${esc(table)}</code> has 0 rows at Step #${ev.seq + 1}.</div>`;
      return;
    }

    const thead = `<tr>${cols.map((c) => `<th>${esc(c)}<div class="mono muted" style="font-size:9px;font-weight:400;">${esc(schema[c])}</div></th>`).join("")}</tr>`;
    const tbody = rows.map((r) => {
      const k = rowKey(table, r);
      const isIns = insertedSet.has(k);
      const updFields = updatedMap.get(k);
      const cls = isIns ? "row-inserted" : updFields ? "row-updated" : "";
      const tds = cols.map((c) => {
        const val = r[c];
        if (updFields && updFields[c]) {
          return `<td><span class="diff-old mono">${esc(String(updFields[c].before))}</span> -> <span class="diff-new mono">${esc(String(updFields[c].after))}</span></td>`;
        }
        if (c === "state" && val) {
          return `<td><span class="state-badge st-${esc(val)}">${esc(val)}</span></td>`;
        }
        const s = val === null || val === undefined ? "—" : String(val);
        return `<td class="mono" style="max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(s)}">${esc(s)}</td>`;
      }).join("");
      return `<tr class="${cls}">${tds}</tr>`;
    }).join("");

    content.innerHTML = `<table class="data-table"><thead>${thead}</thead><tbody>${tbody}</tbody></table>`;
  }

  function rowKey(table, r) {
    if (table === "jobs") return String(r.id);
    if (table === "workers") return String(r.worker_id);
    if (table === "job_events") return String(r.event_id);
    return `${r.parent_job_id}|${r.child_job_id}`;
  }

  function renderTopologySvg(dbState) {
    const jobs = dbState.jobs || [];
    const deps = dbState.job_dependencies || [];
    if (!jobs.length) {
      return `<div style="padding:14px;" class="muted">No jobs persisted at this step yet.</div>`;
    }

    // Topological layer assignment for clean left-to-right DAG layout
    const children = new Map();
    const inDeg = new Map();
    for (const j of jobs) {
      children.set(j.id, []);
      inDeg.set(j.id, 0);
    }
    for (const d of deps) {
      if (children.has(d.parent_job_id) && inDeg.has(d.child_job_id)) {
        children.get(d.parent_job_id).push(d.child_job_id);
        inDeg.set(d.child_job_id, inDeg.get(d.child_job_id) + 1);
      }
    }

    const layer = new Map();
    const q = jobs.filter((j) => inDeg.get(j.id) === 0).map((j) => j.id);
    for (const id of q) layer.set(id, 0);
    while (q.length) {
      const curr = q.shift();
      for (const nxt of children.get(curr) || []) {
        layer.set(nxt, Math.max(layer.get(nxt) || 0, (layer.get(curr) || 0) + 1));
        inDeg.set(nxt, inDeg.get(nxt) - 1);
        if (inDeg.get(nxt) === 0) q.push(nxt);
      }
    }
    for (const j of jobs) {
      if (!layer.has(j.id)) layer.set(j.id, 0);
    }

    const cols = new Map();
    for (const j of jobs) {
      const l = layer.get(j.id);
      if (!cols.has(l)) cols.set(l, []);
      cols.get(l).push(j);
    }

    const nodeW = 190;
    const nodeH = 66;
    const colGap = 70;
    const rowGap = 24;
    const pos = new Map();
    let maxRows = 1;
    for (const [l, list] of cols.entries()) {
      maxRows = Math.max(maxRows, list.length);
      list.forEach((j, idx) => {
        pos.set(j.id, { x: 24 + l * (nodeW + colGap), y: 24 + idx * (nodeH + rowGap) });
      });
    }

    const svgW = Math.max(540, 48 + cols.size * (nodeW + colGap));
    const svgH = Math.max(200, 48 + maxRows * (nodeH + rowGap));

    const edgesSvg = deps.map((d) => {
      const p1 = pos.get(d.parent_job_id);
      const p2 = pos.get(d.child_job_id);
      if (!p1 || !p2) return "";
      const x1 = p1.x + nodeW;
      const y1 = p1.y + nodeH / 2;
      const x2 = p2.x;
      const y2 = p2.y + nodeH / 2;
      const cx = (x1 + x2) / 2;
      return `<path d="M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)" />`;
    }).join("");

    const nodesSvg = jobs.map((j) => {
      const p = pos.get(j.id);
      const color = STATE_COLORS[j.state] || "#94a3b8";
      const sub = `${j.state} · att ${j.attempts}/${j.max_attempts} · tok ${j.lease_token}`;
      const owner = j.lease_owner ? `owner: ${j.lease_owner}` : `prio: ${j.priority}`;
      return `
        <g transform="translate(${p.x}, ${p.y})">
          <rect width="${nodeW}" height="${nodeH}" rx="8" fill="#111827" stroke="${color}" stroke-width="2" />
          <text x="10" y="20" fill="#f1f5f9" font-size="12" font-weight="700" font-family="monospace">${esc(j.id)}</text>
          <text x="10" y="38" fill="${color}" font-size="10.5" font-weight="700" font-family="monospace">${esc(sub)}</text>
          <text x="10" y="54" fill="#94a3b8" font-size="10" font-family="monospace">${esc(owner)}</text>
        </g>
      `;
    }).join("");

    return `
      <div class="dag-canvas-wrap">
        <svg width="${svgW}" height="${svgH}" viewBox="0 0 ${svgW} ${svgH}">
          <defs>
            <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#64748b" />
            </marker>
          </defs>
          ${edgesSvg}
          ${nodesSvg}
        </svg>
      </div>
    `;
  }

  // --- Wiring Events ---

  function bindEvents() {
    document.querySelectorAll("[data-side-tab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.sideTab;
        document.querySelectorAll("[data-side-tab]").forEach((b) => b.classList.toggle("active", b === btn));
        el("panel-presets").classList.toggle("active", target === "presets");
        el("panel-sandbox").classList.toggle("active", target === "sandbox");
      });
    });

    document.querySelectorAll("[data-db-tab]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.dbTab = btn.dataset.dbTab;
        document.querySelectorAll("[data-db-tab]").forEach((b) => b.classList.toggle("active", b === btn));
        if (state.trace) renderDbPanel(state.trace.events[state.stepIdx]);
      });
    });

    el("mode-jobs-btn").addEventListener("click", () => setSandboxMode("jobs"));
    el("mode-dag-btn").addEventListener("click", () => setSandboxMode("dag"));

    el("raw-json-toggle").addEventListener("change", (e) => {
      const raw = e.target.checked;
      if (raw) {
        syncRawJsonFromConfig();
      } else {
        try {
          loadSandboxConfig(JSON.parse(el("raw-json-editor").value));
        } catch (err) {
          alert(`Invalid JSON: ${err.message}`);
          e.target.checked = true;
          return;
        }
      }
      el("sandbox-form-container").classList.toggle("hidden", raw);
      el("sandbox-raw-container").classList.toggle("hidden", !raw);
    });

    el("btn-add-job").addEventListener("click", () => {
      const n = state.sandboxConfig.jobs.length + 1;
      state.sandboxConfig.jobs.push({
        id: `custom-job-${n}`,
        name: "custom_task",
        queue: "default",
        priority: 0,
        max_attempts: 3,
        delay_ms: 0,
        required_capabilities: [],
        behavior: "succeed",
        payload: { idx: n, work_ms: 5 }
      });
      renderSandboxJobs();
      syncRawJsonFromConfig();
    });

    el("btn-add-task").addEventListener("click", () => {
      const n = state.sandboxConfig.tasks.length + 1;
      state.sandboxConfig.tasks.push({
        task_id: `step_${n}`,
        name: `step_${n}`,
        priority: 0,
        max_attempts: 3,
        required_capabilities: [],
        behavior: "succeed",
        payload: {}
      });
      renderSandboxDag();
      syncRawJsonFromConfig();
    });

    el("btn-add-edge").addEventListener("click", () => {
      const tasks = state.sandboxConfig.tasks;
      const a = tasks[0]?.task_id || "parent";
      const b = tasks[1]?.task_id || "child";
      state.sandboxConfig.dependencies.push([a, b]);
      renderSandboxDag();
      syncRawJsonFromConfig();
    });

    el("btn-run-custom").addEventListener("click", runCustomSandbox);

    el("btn-first").addEventListener("click", () => { stopPlayback(); goToStep(0); });
    el("btn-prev").addEventListener("click", () => { stopPlayback(); goToStep(state.stepIdx - 1); });
    el("btn-next").addEventListener("click", () => { stopPlayback(); goToStep(state.stepIdx + 1); });
    el("btn-last").addEventListener("click", () => {
      stopPlayback();
      if (state.trace) goToStep(state.trace.events.length - 1);
    });
    el("btn-play").addEventListener("click", togglePlayback);
    el("play-speed").addEventListener("change", () => {
      if (state.playing) {
        stopPlayback();
        togglePlayback();
      }
    });

    el("step-slider").addEventListener("input", (e) => {
      stopPlayback();
      goToStep(Number(e.target.value));
    });

    el("filter-search").addEventListener("input", renderWaterfall);
    el("filter-kind").addEventListener("change", renderWaterfall);
    el("filter-thread").addEventListener("change", renderWaterfall);

    el("btn-toggle-brief").addEventListener("click", () => {
      const p = el("brief-why");
      const paths = el("brief-paths");
      const hidden = p.classList.toggle("hidden");
      paths.classList.toggle("hidden", hidden);
      el("btn-toggle-brief").textContent = hidden ? "Show" : "Hide";
    });

    window.addEventListener("keydown", (e) => {
      if (["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement?.tagName)) return;
      if (e.key === "ArrowLeft") { e.preventDefault(); stopPlayback(); goToStep(state.stepIdx - 1); }
      else if (e.key === "ArrowRight") { e.preventDefault(); stopPlayback(); goToStep(state.stepIdx + 1); }
      else if (e.key === "Home") { e.preventDefault(); stopPlayback(); goToStep(0); }
      else if (e.key === "End" && state.trace) { e.preventDefault(); stopPlayback(); goToStep(state.trace.events.length - 1); }
      else if (e.key === " ") { e.preventDefault(); togglePlayback(); }
    });
  }

  async function boot() {
    bindEvents();
    try {
      await detectRuntime();
      state.presets = await apiGetPresets();
      renderPresets();
      if (state.presets.length > 0) {
        await selectAndRunPreset(state.presets[0].id);
      }
    } catch (err) {
      hideLoading();
      alert(`Initialization failed: ${err.message}`);
    }
  }

  boot();
})();
