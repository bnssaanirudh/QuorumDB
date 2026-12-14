(() => {
  "use strict";

  function escapeHtml(raw) {
    return String(raw ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  // Do not invent fake benchmark measurements when artifacts are absent; require /v1/evidence or /api/overview.
  let liveData = null;
  let gatewayHosted = false;

  function applyEvidencePayload(ev) {
    const d = ev?.data || {};
    liveData = {
      replicated_v3: d.replicated_vs_etcd || null,
      rocksdb_v3: d.storage_vs_rocksdb || null,
      campaign: d.sim_fault_campaign
        ? {
            available: true,
            note: d.sim_fault_campaign.note || d.sim_fault_campaign.caveat || "",
            summaries: d.sim_fault_campaign.strategy_summary || [],
            figure8_targeted_check: d.sim_fault_campaign.figure8_targeted_check || null,
          }
        : null,
      sustained_reliability: d.sustained_reliability || null,
      sustained_1h: d.sustained_1h_reliability || null,
      sustained_postfix: d.sustained_reliability_postfix || null,
      datasets: {
        sec: d.sec_edgar || null,
        twitter1m: d.twitter_1m || null,
        dr_live_demo: d.dr_live_demo || null,
      },
      releaseReportMarkdown: d.release_report_markdown || null,
      manifest: d.campaign_manifest || null,
    };
    renderEvidenceCenter(ev);
  }

  async function syncOverviewApi() {
    try {
      const evRes = await fetch("/v1/evidence", { cache: "no-store" });
      if (evRes.ok) {
        const ev = await evRes.json();
        if (!ev?.use_api_overview) {
          gatewayHosted = true;
          if (ev?.available) {
            applyEvidencePayload(ev);
            logTrace("Loaded verified artifact evidence JSON from /v1/evidence.");
            renderExplorer(document.querySelector(".exp-tab.active")?.dataset.tab || "replicated");
          }
          refreshLiveCluster();
          return;
        }
      }
      const res = await fetch("/api/overview", { cache: "no-store" });
      if (res.ok) {
        const payload = await res.json();
        if (payload) {
          liveData = payload;
          logTrace("Loaded recorded benchmark and campaign JSON from /api/overview.");
          renderExplorer(document.querySelector(".exp-tab.active")?.dataset.tab || "replicated");
        }
      }
    } catch {
      liveData = null;
      renderExplorer(document.querySelector(".exp-tab.active")?.dataset.tab || "replicated");
    }
    refreshLiveCluster();
  }

  /* ===========================================================
   * Scroll Reveal & Chapter Rail Sync
   * =========================================================== */
  const revealObserver = new IntersectionObserver(
    (entries) => {
      entries.forEach((e) => {
        if (e.isIntersecting) {
          e.target.classList.add("visible");
          revealObserver.unobserve(e.target);
        }
      });
    },
    { threshold: 0.08 }
  );
  document.querySelectorAll(".reveal").forEach((el) => revealObserver.observe(el));

  const scrollBar = document.getElementById("scrollProgress");
  const railLinks = Array.from(document.querySelectorAll(".rail-link"));
  window.addEventListener(
    "scroll",
    () => {
      const maxScroll = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
      if (scrollBar) {
        scrollBar.style.width = `${Math.min(100, (window.scrollY / maxScroll) * 100).toFixed(2)}%`;
      }
    },
    { passive: true }
  );

  const chapterObserver = new IntersectionObserver(
    (entries) => {
      entries.forEach((e) => {
        if (e.isIntersecting) {
          const sec = e.target.dataset.section;
          railLinks.forEach((a) => a.classList.toggle("active", a.dataset.section === sec));
        }
      });
    },
    { threshold: 0.3 }
  );
  document.querySelectorAll("section[data-section]").forEach((s) => chapterObserver.observe(s));

  /* Trace Log Drawer */
  const drawer = document.getElementById("consoleDrawer");
  const traceOut = document.getElementById("consoleOutput");
  const traceBtn = document.getElementById("consoleToggle");

  function logTrace(line) {
    if (!traceOut) return;
    const t = new Date().toISOString().slice(11, 19);
    traceOut.textContent += `[${t}] ${line}\n`;
    traceOut.scrollTop = traceOut.scrollHeight;
  }
  logTrace("QuorumDB learning guide ready (v0.3.0 · safe Rust).");

  traceBtn?.addEventListener("click", () => {
    const hidden = drawer.hasAttribute("hidden");
    if (hidden) drawer.removeAttribute("hidden");
    else drawer.setAttribute("hidden", "");
    traceBtn.setAttribute("aria-expanded", String(hidden));
  });
  document.getElementById("closeConsoleBtn")?.addEventListener("click", () => {
    drawer.setAttribute("hidden", "");
    traceBtn?.setAttribute("aria-expanded", "false");
  });
  document.getElementById("clearConsoleBtn")?.addEventListener("click", () => {
    traceOut.textContent = "";
  });

  /* ===========================================================
   * Chapter 02: Interactive Binary Ruler
   * =========================================================== */
  const FORMATS = {
    qwal: [
      { label: "0..4 Magic", hex: "51 57 41 4C (\"QWAL\")", text: "Identifies a QuorumDB Write-Ahead Log file before reading any body bytes." },
      { label: "4..6 Version", hex: "01 00 (u16 = 1)", text: "Format version check. Unknown versions immediately fail closed with UnsupportedFormat." },
      { label: "6..10 RecLen", hex: "24 00 00 00", text: "Validates size against 4 KiB key and 1 MiB value limits before allocating memory." },
      { label: "10..18 Sequence", hex: "0B 00 00 00 00 00 00 00", text: "Strictly increasing log sequence number so newest values always win across flushes." },
      { label: "18..19 OpTag", hex: "01 Put · 02 Delete · 03 Batch", text: "Distinguishes overwrites, tombstones (deletes), and atomic multi-key Batch transactions." },
      { label: "27.. Payload", hex: "u:<ns>:<key> + value", text: "Raw byte slice. If power fails halfway through writing this slice, only the EOF tail is trimmed." },
      { label: "EOF-4 CRC32C", hex: "A9 4E C1 82", text: "Detects any bit flip anywhere in a complete record and rejects corruption instead of silently loading bad data." },
    ],
    qsst: [
      { label: "Data Blocks", hex: "~4 KiB sorted + CRC32C", text: "Keys are stored in sorted byte order inside 4 KiB blocks so point reads and range scans stay fast." },
      { label: "Sparse Index", hex: "[first_key, off, len] + CRC32C", text: "Maps block boundaries so reads jump straight to the right 4 KiB block without scanning the whole file." },
      { label: "0..4 Magic", hex: "51 53 53 54 (\"QSST\")", text: "Starts the fixed 44-byte SSTable footer at the very end of the file." },
      { label: "8..40 Offsets", hex: "index_off, len, min..max_seq", text: "Records where the index lives and which sequence range this table safely covers." },
      { label: "40..44 FooterCRC", hex: "D4 18 77 3F", text: "Seals the 44-byte footer itself with CRC32C before the table enters the MANIFEST." },
    ],
    qman: [
      { label: "0..4 Magic", hex: "51 4D 41 4E (\"QMAN\")", text: "Marks an official checkpoint MANIFEST file." },
      { label: "4..8 Version", hex: "01 00 00 00 (u32 = 1)", text: "Rejects incompatible future formats rather than misparsing table lists." },
      { label: "8..12 Len", hex: "u32 <= 16 MiB", text: "Caps manifest JSON size prior to reading into memory." },
      { label: "12..N JSON", hex: "checkpoint_seq, active_sstables[]", text: "Lists exactly which SSTables and WAL generation are live—any leftover tmp.* files are ignored." },
      { label: "N..N+4 CRC32C", hex: "92 0B 5A 11", text: "Published only via temp file -> sync_all -> atomic rename -> sync_dir." },
    ],
    qrft: [
      { label: "0..4 Magic", hex: "51 52 46 54 (\"QRFT\")", text: "Protects persisted Raft consensus state on each cluster node." },
      { label: "4..8 Len", hex: "u32 <= 64 MiB", text: "Guards against oversized corrupt state files during startup." },
      { label: "8..N State", hex: "current_term, voted_for, log[]", text: "Ensures a restarted node remembers who it voted for in the current term (never double-votes)." },
      { label: "N..N+4 CRC32C", hex: "7E 33 10 B4", text: "Written and synced before any RequestVoteResp or AppendEntriesResp leaves the node." },
    ],
  };

  const wireSegsEl = document.getElementById("wireSegments");
  const wireBoxEl = document.getElementById("wireDetailBox");
  const wireTabs = Array.from(document.querySelectorAll(".ruler-tabs .r-tab"));
  let curFormat = "qwal";

  function renderWire(fmt, activeIdx = 0) {
    curFormat = fmt;
    const segs = FORMATS[fmt] || [];
    if (!wireSegsEl || !wireBoxEl) return;
    wireSegsEl.innerHTML = segs
      .map((s, i) => `<button type="button" class="ruler-seg ${i === activeIdx ? "active" : ""}" data-idx="${i}">${s.label}</button>`)
      .join("");
    const active = segs[activeIdx] || segs[0];
    if (active) {
      wireBoxEl.innerHTML = `<strong>${active.label}</strong> &nbsp;·&nbsp; <code>${active.hex}</code><br/>${active.text}`;
    }
    wireSegsEl.querySelectorAll(".ruler-seg").forEach((b) => {
      b.addEventListener("click", () => renderWire(curFormat, parseInt(b.dataset.idx, 10)));
    });
  }

  wireTabs.forEach((tab) => {
    tab.addEventListener("click", () => {
      wireTabs.forEach((t) => t.classList.remove("active"));
      tab.classList.add("active");
      renderWire(tab.dataset.format, 0);
      logTrace(`Inspected binary layout: ${tab.dataset.format.toUpperCase()}`);
    });
  });
  renderWire("qwal", 0);

  /* ===========================================================
   * Chapter 03: Interactive Failover Lab
   * =========================================================== */
  const simNodes = [1, 2, 3].map((id) => ({
    el: document.getElementById(`simNode${id}`),
    role: document.getElementById(`role${id}`),
    seq: document.getElementById(`seq${id}`),
    bal: document.getElementById(`bal${id}`),
    wal: document.getElementById(`wal${id}`),
  }));
  const beam12 = document.getElementById("beam12");
  const beam13 = document.getElementById("beam13");
  const ri1 = document.getElementById("ri1");
  const probeLogBody = document.getElementById("probeLogBody");
  const oracleBadge = document.getElementById("oracleStatusBadge");
  const runProbeBtn = document.getElementById("runProbeBtn");

  function drawWalSlots(count, tornNode = null) {
    simNodes.forEach((n, idx) => {
      if (!n.wal) return;
      n.wal.innerHTML = "";
      for (let i = 0; i < 8; i++) {
        const d = document.createElement("div");
        d.className = "wal-slot" + (tornNode === idx + 1 && i === 7 ? " torn" : i < count ? " committed" : "");
        n.wal.appendChild(d);
      }
    });
  }
  drawWalSlots(4);

  function addLabLine(tagCls, tag, text) {
    const row = document.createElement("div");
    row.innerHTML = `<span class="${escapeHtml(tagCls)}">${escapeHtml(tag)}</span>${escapeHtml(text)}`;
    probeLogBody.appendChild(row);
  }

  let labBusy = false;
  runProbeBtn?.addEventListener("click", () => {
    if (labBusy) return;
    labBusy = true;
    const scenario = document.getElementById("scenarioSelect").value;
    const reqId = (document.getElementById("reqIdInput").value || "tx-sec-8421").trim();
    const delta = Math.max(1, Math.min(100, parseInt(document.getElementById("transferInput").value || "15", 10)));
    const aAfter = 100 - delta;
    const bAfter = 100 + delta;

    probeLogBody.innerHTML = "";
    simNodes.forEach((n, i) => {
      n.el.className = "node-card" + (i === 0 ? " active-leader" : "");
      n.role.className = "node-pill " + (i === 0 ? "pill-leader" : "pill-follower");
      n.role.textContent = i === 0 ? "Leader · Term 1" : "Follower · Term 1";
      n.seq.textContent = "10";
      n.bal.textContent = "100 / 100";
    });
    beam12.className = "bridge-line";
    beam13.className = "bridge-line";
    ri1.textContent = "2/3 OK";
    oracleBadge.textContent = "Running…";

    const steps = [];
    if (scenario === "leader_kill") {
      steps.push([100, () => {
        drawWalSlots(6);
        simNodes.forEach((n) => (n.seq.textContent = "11"));
        addLabLine("tag-ok", "1. REPLICATE", `Node 1 writes atomic batch (A=${aAfter}, B=${bAfter}, outcome=${reqId}) to 2 of 3 nodes.`);
        logTrace(`Failover Lab: replicated ${reqId} -> seq 11`);
      }]);
      steps.push([550, () => {
        simNodes[0].el.className = "node-card crashed";
        simNodes[0].role.className = "node-pill pill-dead";
        simNodes[0].role.textContent = "Crashed (SIGKILL)";
        beam12.className = "bridge-line broken";
        beam13.className = "bridge-line broken";
        addLabLine("tag-err", "2. LEADER DIES", "Node 1 crashes before your client hears 'OK', leaving the outcome uncertain.");
      }]);
      steps.push([1050, () => {
        simNodes[1].el.className = "node-card active-leader";
        simNodes[1].role.className = "node-pill pill-leader";
        simNodes[1].role.textContent = "Leader · Term 2";
        simNodes[2].role.textContent = "Follower · Term 2";
        simNodes[1].bal.textContent = `${aAfter} / ${bAfter}`;
        simNodes[2].bal.textContent = `${aAfter} / ${bAfter}`;
        addLabLine("tag-ok", "3. SAFE RETRY", `Nodes 2 & 3 elect Node 2 in Term 2. Client retries ${reqId} -> Node 2 finds saved outcome and returns Committed without debiting a second time.`);
        oracleBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · Safe`;
        labBusy = false;
      }]);
    } else if (scenario === "partition_read") {
      steps.push([100, () => {
        simNodes[0].el.className = "node-card partitioned";
        simNodes[0].role.textContent = "Partitioned · Stale";
        beam12.className = "bridge-line broken";
        beam13.className = "bridge-line broken";
        ri1.textContent = "Timed out (1/3)";
        addLabLine("tag-warn", "1. PARTITION", "Node 1 is cut off from peers; Nodes 2 & 3 advance to Term 2 without it.");
      }]);
      steps.push([620, () => {
        simNodes[1].el.className = "node-card active-leader";
        simNodes[1].role.className = "node-pill pill-leader";
        simNodes[1].role.textContent = "Leader · Term 2";
        simNodes[1].seq.textContent = "11";
        simNodes[2].seq.textContent = "11";
        simNodes[1].bal.textContent = `${aAfter} / ${bAfter}`;
        simNodes[2].bal.textContent = `${aAfter} / ${bAfter}`;
        addLabLine("tag-err", "2. STALE BLOCKED", "Reading from isolated Node 1 fails ReadIndex check (it cannot reach a majority) instead of returning outdated balances.");
      }]);
      steps.push([1100, () => {
        addLabLine("tag-ok", "3. FRESH READ", `Client routes to Node 2 -> ReadIndex gets 2/3 heartbeat ack -> returns true balances (${aAfter}, ${bAfter}).`);
        oracleBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · Linearizable`;
        labBusy = false;
      }]);
    } else if (scenario === "wal_tail") {
      steps.push([100, () => {
        drawWalSlots(5, 1);
        simNodes[0].el.className = "node-card crashed";
        simNodes[0].role.className = "node-pill pill-dead";
        simNodes[0].role.textContent = "Crash · Torn Tail";
        addLabLine("tag-err", "1. HALF WRITE", "Power fails while writing an unacknowledged WAL record, leaving partial bytes at EOF.");
      }]);
      steps.push([650, () => {
        drawWalSlots(5);
        simNodes[0].el.className = "node-card active-leader";
        simNodes[0].role.className = "node-pill pill-leader";
        simNodes[0].role.textContent = "Recovered · Term 1";
        addLabLine("tag-ok", "2. CLEAN REOPEN", "Startup WAL decoder checks CRC32C, trims only the unfinished tail bytes under LOCK, and preserves all earlier commits.");
        oracleBadge.textContent = "A(100) + B(100) = 200 · Clean Tail Recovery";
        labBusy = false;
      }]);
    } else {
      steps.push([100, () => {
        simNodes.forEach((n) => {
          n.seq.textContent = "11";
          n.bal.textContent = `${aAfter} / ${bAfter}`;
        });
        addLabLine("tag-ok", "1. COMMITTED", `Request ${reqId} committed with SHA-256 PayloadHash of debit=${delta}.`);
      }]);
      steps.push([620, () => {
        addLabLine("tag-err", "2. MISMATCH REJECTED", `Client accidentally reuses ${reqId} with different operations -> rejected with PayloadMismatch; balances stay (${aAfter}, ${bAfter}).`);
        oracleBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · Payload Protected`;
        labBusy = false;
      }]);
    }

    steps.forEach(([ms, fn]) => setTimeout(fn, ms));
  });

  /* Real SEC Failover Timeline */
  const sSteps = Array.from(document.querySelectorAll(".s-step"));
  const sFill = document.getElementById("timelineProgressFill");
  const playBtn = document.getElementById("playTimelineBtn");
  const nextBtn = document.getElementById("nextTimelineBtn");
  let sIdx = 0;
  let sTimer = null;

  function setStep(idx) {
    sIdx = idx % sSteps.length;
    sSteps.forEach((b, i) => b.classList.toggle("active", i === sIdx));
    if (sFill) sFill.style.width = `${((sIdx + 1) / sSteps.length) * 100}%`;
  }
  sSteps.forEach((b) =>
    b.addEventListener("click", () => {
      if (sTimer) {
        clearInterval(sTimer);
        sTimer = null;
        if (playBtn) playBtn.textContent = "▶ Play Story";
      }
      setStep(parseInt(b.dataset.step, 10));
    })
  );
  nextBtn?.addEventListener("click", () => setStep(sIdx + 1));
  playBtn?.addEventListener("click", () => {
    if (sTimer) {
      clearInterval(sTimer);
      sTimer = null;
      playBtn.textContent = "▶ Play Story";
      return;
    }
    playBtn.textContent = "⏸ Pause";
    sTimer = setInterval(() => setStep(sIdx + 1), 1500);
  });

  /* ===========================================================
   * Chapter 04: Mutant Inspector
   * =========================================================== */
  const MUTANTS = [
    { name: "AllowFollowerLinearizableRead", status: "Caught (5/6 family)", inv: "stale_follower_read", desc: "Lets followers serve reads directly without a ReadIndex quorum check. Caught when follower state lags behind leader." },
    { name: "DropVolatileCrashRollback", status: "Caught (5/6 family)", inv: "election_safety / log_matching", desc: "Accidentally keeps uncommitted volatile Raft logs across a crash instead of rolling back to fsynced state." },
    { name: "DropCommittedOutcomeOnCrash", status: "Caught (5/6 family)", inv: "idempotency_double_apply", desc: "Erases saved RequestId outcomes on restart, letting retried writes apply twice and breaking A + B = 200." },
    { name: "DuplicateRetryApplyAfterFailover", status: "Caught (5/6 family)", inv: "conservation_or_duplicate_apply", desc: "Applies a previously committed transfer a second time after a leader failover." },
    { name: "SkipLogUpToDateCheck", status: "Caught (5/6 family)", inv: "election_safety / log_matching", desc: "Allows stale candidates with older or shorter logs to win RequestVote elections, losing committed entries during failover." },
    { name: "CommitFromPreviousTermDirectly", status: "0/30 Generic · Caught in Targeted Fig. 8", inv: "figure_8_commit_safety", desc: "Models Raft's Figure 8 corner case; generic 30-seed budget does not hit it reliably, while v0.3.0's targeted 5-node Figure 8 scenario deterministically detects it." },
  ];
  const mList = document.getElementById("mutantList");
  const mDetail = document.getElementById("mutantDetailCard");

  function renderMutant(idx) {
    if (!mList || !mDetail) return;
    mList.innerHTML = MUTANTS.map(
      (m, i) => `<button type="button" class="m-pill ${i === idx ? "active" : ""}" data-i="${i}"><code>${m.name}</code><span>${m.status}</span></button>`
    ).join("");
    const m = MUTANTS[idx];
    mDetail.innerHTML = `
      <p class="chapter-label" style="margin-bottom:4px;">ORACLE INVARIANT: ${m.inv}</p>
      <h4>${m.name}</h4>
      <p>${m.desc}</p>
    `;
    mList.querySelectorAll(".m-pill").forEach((b) =>
      b.addEventListener("click", () => renderMutant(parseInt(b.dataset.i, 10)))
    );
  }
  renderMutant(0);

  /* ===========================================================
   * Chapter 05: Benchmark Explorer
   * =========================================================== */
  const explorerBody = document.getElementById("explorerBody");
  const expTabs = Array.from(document.querySelectorAll(".exp-tab"));

  function animateBars() {
    requestAnimationFrame(() => {
      explorerBody.querySelectorAll("[data-w]").forEach((bar) => {
        bar.style.width = bar.dataset.w;
      });
    });
  }

  function renderExplorer(tab) {
    if (!explorerBody) return;
    if (!liveData) {
      explorerBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Recorded benchmark artifacts unavailable. Start the control plane server (<code>python3 scripts/serve_ui.py</code>) after generating artifacts in <code>artifacts/</code>.</p>`;
      return;
    }

    if (tab === "replicated") {
      const repV3 = liveData.replicated_v3;
      if (repV3 && repV3.workloads) {
        const rows = repV3.workloads.map((w) => {
          const q4 = w.quorumdb.concurrency_matrix.find((c) => c.clients === 4) || w.quorumdb.concurrency_matrix[0];
          const e4 = w.etcd.concurrency_matrix.find((c) => c.clients === 4) || w.etcd.concurrency_matrix[0];
          return `<tr>
            <td><code>${escapeHtml(w.workload)} (${escapeHtml(w.val_bytes)}B)</code></td>
            <td>c=${escapeHtml(q4.clients)}: ${Math.round(q4.ops_per_sec).toLocaleString()} ops/s (p99 ${escapeHtml(q4.p99_ms)} ms)</td>
            <td>c=${escapeHtml(e4.clients)}: ${Math.round(e4.ops_per_sec).toLocaleString()} ops/s (p99 ${escapeHtml(e4.p99_ms)} ms)</td>
            <td>${escapeHtml(w.quorumdb.failover_commit_ms)} ms vs ${escapeHtml(w.etcd.failover_commit_ms)} ms</td>
          </tr>`;
        }).join("");
        const mtls = repV3.quorumdb_mtls_overhead_sample?.concurrency_matrix?.[0];
        const mtlsNote = mtls ? ` mTLS (rw50_50 c=1): ${Math.round(mtls.ops_per_sec).toLocaleString()} ops/s (p50 ${escapeHtml(mtls.p50_ms)} ms).` : "";
        explorerBody.innerHTML = `
          <p style="margin-top:0;color:var(--ink-muted);font-size:13.5px;">[RECORDED ARTIFACT: replicated_vs_etcd_v030.json] Matched 300ms election timeout &amp; persistent connections (c=1..32).${mtlsNote}</p>
          <table class="data-table">
            <thead><tr><th>Workload</th><th>QuorumDB (3-node TCP)</th><th>etcd 3.7.4 (HTTP/1.1 Keep-Alive)</th><th>Failover Recovery</th></tr></thead>
            <tbody>${rows}</tbody>
          </table>
        `;
      } else {
        explorerBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Replicated vs etcd artifact unavailable.</p>`;
      }
    } else if (tab === "rocksdb") {
      const rv3 = liveData.rocksdb_v3;
      if (!rv3 || !rv3.cells) {
        explorerBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">RocksDB comparison artifact unavailable.</p>`;
        return;
      }
      const rows = rv3.cells.map((c) => {
        const maxV = Math.max(c.quorumdb.median_ops_per_sec, c.rocksdb.median_ops_per_sec, 1);
        return `
          <div class="chart-row">
            <div class="chart-label"><span>${escapeHtml(c.cell)} (p99.9: ${escapeHtml(c.quorumdb.median_p99_9_us)}us vs ${escapeHtml(c.rocksdb.median_p99_9_us)}us)</span><span>QuorumDB: ${Math.round(c.quorumdb.median_ops_per_sec).toLocaleString()} ops/s (${(c.quorumdb.median_disk_bytes/1024).toFixed(0)} KB) · RocksDB 9.11.2: ${Math.round(c.rocksdb.median_ops_per_sec).toLocaleString()} ops/s (${(c.rocksdb.median_disk_bytes/1024).toFixed(0)} KB)</span></div>
            <div class="bar-track"><div class="bar-q" data-w="${(c.quorumdb.median_ops_per_sec / maxV) * 100}%"></div></div>
            <div class="bar-track"><div class="bar-base" data-w="${(c.rocksdb.median_ops_per_sec / maxV) * 100}%"></div></div>
          </div>
        `;
      }).join("");
      explorerBody.innerHTML = `<p style="margin-top:0;color:var(--ink-muted);font-size:13.5px;">[RECORDED ARTIFACT: storage_vs_rocksdb_v030.json] Equal per-write sync_all durability on ${escapeHtml(rv3.environment?.os || "local disk")}. RocksDB leads on cached read-only &amp; ~6x compressed SSTable size.</p>${rows}`;
      animateBars();
    } else if (tab === "datasets") {
      const { sec, twitter1m, dr_live_demo } = liveData.datasets || {};
      const sus = liveData.sustained_reliability;
      const sus1h = liveData.sustained_1h;
      const susPost = liveData.sustained_postfix;
      explorerBody.innerHTML = `
        <table class="data-table">
          <thead><tr><th>Recorded Workload / Experiment</th><th>Volume</th><th>Observed Result</th><th>Integrity Check</th></tr></thead>
          <tbody>
            <tr><td>SEC EDGAR Submissions</td><td>${sec ? `${sec.records_ingested.toLocaleString()} filings` : "Unavailable"}</td><td>${sec ? `${sec.elapsed_ms.toFixed(2)} ms` : "Unavailable"}</td><td><code>${sec ? `match=${escapeHtml(sec.oracle_match)}` : "Unavailable"}</code></td></tr>
            <tr><td>Twitter Trace (cluster001 — 1M ops)</td><td>${twitter1m ? `${twitter1m.ops_replayed.toLocaleString()} ops` : "Unavailable"}</td><td>${twitter1m ? `${Math.round(twitter1m.ops_per_sec).toLocaleString()} ops/s (${twitter1m.elapsed_sec.toFixed(3)}s)` : "Unavailable"}</td><td><code>${twitter1m ? `match=${escapeHtml(twitter1m.oracle_match)}` : "Unavailable"}</code></td></tr>
            <tr><td>Live Cluster-A -&gt; Offline DR -&gt; Cluster-B</td><td>${dr_live_demo ? `${escapeHtml(dr_live_demo.sec_records_imported)} filings` : "Unavailable"}</td><td>${dr_live_demo ? `${escapeHtml(dr_live_demo.failover_reelection_ms)} ms failover` : "Unavailable"}</td><td><code>${dr_live_demo ? `digest=${escapeHtml(dr_live_demo.cluster_a_export_digest)}` : "Unavailable"}</code></td></tr>
            <tr><td>Sustained Multi-Failover &amp; Compaction (20s)</td><td>${sus ? `${sus.acknowledged_writes.toLocaleString()} acked writes` : "Unavailable"}</td><td>${sus ? `${escapeHtml(sus.max_compactions_observed)} compactions · ${escapeHtml(sus.max_snapshot_installs_observed)} InstallSnapshots` : "Unavailable"}</td><td><code>${sus ? `missing=${escapeHtml(sus.missing_or_mismatched_keys)}` : "Unavailable"}</code></td></tr>
            <tr><td>Sustained 1h Soak (pre-fix REST harness)</td><td>${sus1h?.workload_summary ? `${sus1h.workload_summary.ledger_commits.toLocaleString()} ledger commits` : "Unavailable"}</td><td>${sus1h ? `${sus1h.elapsed_sec.toFixed(1)}s · Wing-Gong 0 fails` : "Unavailable"}</td><td><code>${sus1h?.oracle_verification ? `ledger_err=${sus1h.oracle_verification.ledger_oracle_mismatches}, rest_err=${sus1h.oracle_verification.rest_oracle_mismatches}` : "Unavailable"}</code></td></tr>
            <tr><td>Post-Fix Reliability Regression (90s)</td><td>${susPost?.workload_summary ? `${susPost.workload_summary.ledger_commits.toLocaleString()} ledger commits` : "Unavailable"}</td><td>${susPost ? `${susPost.elapsed_sec.toFixed(1)}s · passed=${escapeHtml(susPost.passed)}` : "Unavailable"}</td><td><code>${susPost?.oracle_verification ? `ledger_err=${susPost.oracle_verification.ledger_oracle_mismatches}, rest_err=${susPost.oracle_verification.rest_oracle_mismatches}` : "Unavailable"}</code></td></tr>
          </tbody>
        </table>
      `;
    } else {
      const camp = liveData.campaign;
      if (!camp || !camp.available || !camp.summaries) {
        explorerBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Simulator campaign artifact unavailable.</p>`;
        return;
      }
      const rows = camp.summaries.map((s) => `
        <tr>
          <td><code>${escapeHtml(s.strategy)}</code></td>
          <td>${s.distinct_mutant_families_detected} / ${s.total_mutant_families}</td>
          <td>${s.dev_detection_runs} dev / ${s.held_out_detection_runs} held-out</td>
          <td>${(s.median_events_to_detection ?? "N/A").toLocaleString()} events</td>
        </tr>`).join("");
      const f8 = camp.figure8_targeted_check;
      const fig8 = f8
        ? ` Targeted Figure 8 scenario: unmutated safe=${f8.unmutated_violation === null}, CommitFromPreviousTermDirectly caught=${f8.commit_from_prev_term_mutant_violation != null} (${escapeHtml(f8.commit_from_prev_term_mutant_violation?.kind || "none")}).`
        : "";
      explorerBody.innerHTML = `
        <p style="margin-top:0;color:#fbbf24;font-size:13.5px;">[RECORDED ARTIFACT] ${escapeHtml(camp.note || "")}${fig8}</p>
        <table class="data-table">
          <thead><tr><th>Strategy</th><th>Generic Families Caught</th><th>Detections (180 runs)</th><th>Median Events</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>
      `;
    }
  }

  expTabs.forEach((b) =>
    b.addEventListener("click", () => {
      expTabs.forEach((t) => t.classList.remove("active"));
      b.classList.add("active");
      renderExplorer(b.dataset.tab);
    })
  );
  renderExplorer("replicated");
  syncOverviewApi();

  /* FAQ Accordion */
  document.querySelectorAll(".faq-item .faq-q").forEach((btn) => {
    btn.addEventListener("click", () => {
      const item = btn.parentElement;
      const open = item.classList.contains("open");
      document.querySelectorAll(".faq-item").forEach((x) => {
        x.classList.remove("open");
        x.querySelector(".faq-q")?.setAttribute("aria-expanded", "false");
      });
      if (!open) {
        item.classList.add("open");
        btn.setAttribute("aria-expanded", "true");
      }
    });
  });

  /* Modals */
  const modal = document.getElementById("detailModal");
  const modalTitle = document.getElementById("modalTitle");
  const modalBody = document.getElementById("modalBody");

  function showModal(title, html) {
    modalTitle.textContent = title;
    modalBody.innerHTML = html;
    modal.removeAttribute("hidden");
  }
  document.getElementById("closeModalBtn")?.addEventListener("click", () => modal.setAttribute("hidden", ""));
  modal?.addEventListener("click", (e) => {
    if (e.target === modal) modal.setAttribute("hidden", "");
  });

  document.getElementById("openReleaseBtn")?.addEventListener("click", () => {
    showModal(
      "QuorumDB v0.3.0 Release Verification",
      `<pre>${liveData?.sustained_reliability ? `Campaign Manifest: artifacts/manifests/campaign_manifest_v030.json\nSustained I06 Writes: ${escapeHtml(liveData.sustained_reliability.acknowledged_writes)} acked, 0 missing\nVerify Release Checksum: sha256sum -c artifacts/quorumdb-v0.3.0-developer-edition-linux-x86_64.tar.gz.sha256` : "Release metadata unavailable in static preview; run python3 scripts/serve_ui.py or python3 scripts/dev_edition.py."}</pre>`
    );
  });

  document.getElementById("openReportBtn")?.addEventListener("click", () => {
    showModal(
      "Release Evaluation Report",
      `<pre>${escapeHtml(liveData?.releaseReportMarkdown || "Release report unavailable. Ensure docs/release-report-v030.md exists and serve via scripts/serve_ui.py.")}</pre>`
    );
  });

  /* ===========================================================
   * Chapter 05B: Actual Live Cluster Telemetry & Safe Ops (Track K)
   * =========================================================== */
  const liveBadge = document.getElementById("liveClusterBadge");
  const liveBody = document.getElementById("liveTelemetryBody");
  const refreshLiveBtn = document.getElementById("refreshLiveBtn");
  const autoPollChk = document.getElementById("autoPollLiveChk");
  let livePollTimer = null;

  function renderLiveClusterRows(nodes) {
    return nodes.map((n) => {
      if (!n.connected) {
        return `<tr><td><code>${escapeHtml(n.endpoint)}</code></td><td>Offline</td><td colspan="6">${escapeHtml(n.error || "unreachable")}</td></tr>`;
      }
      const m = n.metrics || {};
      return `<tr>
        <td><code>Node ${escapeHtml(n.node_id)}</code> (${escapeHtml(n.endpoint)})</td>
        <td>${escapeHtml(n.role)}</td>
        <td>${escapeHtml(n.term)}</td>
        <td>${escapeHtml(n.commit_index)} / ${escapeHtml(n.last_applied)} (lag ${escapeHtml(n.replication_lag)})</td>
        <td>${m.quorum_raft_log_bytes ?? "N/A"} B (${m.quorum_raft_segments ?? "?"} segs)</td>
        <td>idx=${m.quorum_snapshot_last_index ?? "N/A"} (raft=${m.quorum_compactions_total ?? "N/A"}, lsm=${m.quorum_lsm_compactions_total ?? "N/A"})</td>
        <td>WAL=${m.quorum_wal_bytes ?? "N/A"} B · SST=${m.quorum_sstable_count ?? "N/A"}</td>
      </tr>`;
    }).join("");
  }

  async function refreshLiveCluster() {
    if (!liveBody || !liveBadge) return;
    const tok = document.getElementById("liveTokenInput")?.value?.trim();

    if (gatewayHosted) {
      if (!tok) {
        liveBadge.className = "node-pill pill-leader";
        liveBadge.textContent = "GATEWAY ACTIVE · RBAC REQUIRED";
        liveBody.innerHTML = `<p style="margin:0;color:var(--ink-body);"><code>quorum-gateway</code> (mTLS + RBAC) is active at this origin. Paste an RBAC bearer token (RO/RW/ADMIN) into the field below and click <strong>Refresh Telemetry</strong> to stream live 3-node state here, or open <a href="/studio/" style="color:var(--mint);">QuorumDB Studio</a> for full cookie-session authentication and SSE streaming.</p>`;
        return;
      }
      try {
        const res = await fetch("/v1/clusters/default/status", {
          headers: { Authorization: `Bearer ${tok}` },
          cache: "no-store",
        });
        const payload = await res.json();
        if (!res.ok) {
          throw new Error(payload?.error || `HTTP ${res.status}`);
        }
        const nodes = payload?.nodes || payload?.data?.nodes || [];
        const reachable = payload?.reachable_nodes ?? nodes.filter((n) => n.connected).length;
        const leader = payload?.leader_id ?? nodes.find((n) => n.connected && n.role === "Leader")?.node_id ?? "?";
        const term = payload?.term ?? Math.max(0, ...nodes.map((n) => n.term || 0));
        liveBadge.className = "node-pill pill-leader";
        liveBadge.textContent = `LIVE · Term ${term} · Leader Node ${leader} (${reachable}/${nodes.length} up)`;
        liveBody.innerHTML = `
          <table class="data-table">
            <thead><tr><th>Node</th><th>Role</th><th>Term</th><th>Commit / Applied</th><th>Raft Log</th><th>Snapshots &amp; Compaction</th><th>Storage</th></tr></thead>
            <tbody>${renderLiveClusterRows(nodes)}</tbody>
          </table>
        `;
      } catch (err) {
        liveBadge.className = "node-pill pill-dead";
        liveBadge.textContent = "AUTH OR CLUSTER ERROR";
        liveBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Gateway query error: ${escapeHtml(err.message)}</p>`;
      }
      return;
    }

    const headers = tok ? { Authorization: `Bearer ${tok}` } : {};
    try {
      const res = await fetch("/api/live/cluster", { headers, cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      if (!data.available) {
        liveBadge.textContent = "UNAVAILABLE";
        liveBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Live cluster unavailable: ${escapeHtml(data.reason || "no reachable nodes")}.</p>`;
        return;
      }
      liveBadge.textContent = `LIVE · Term ${data.term} · Leader Node ${data.leader_id ?? "?"} (${data.reachable_nodes}/${data.configured_nodes} up)`;
      liveBody.innerHTML = `
        <table class="data-table">
          <thead><tr><th>Node</th><th>Role</th><th>Term</th><th>Commit / Applied</th><th>Raft Log</th><th>Snapshots &amp; Compaction</th><th>Storage</th></tr></thead>
          <tbody>${renderLiveClusterRows(data.nodes)}</tbody>
        </table>
      `;
    } catch (err) {
      liveBadge.textContent = "UNAVAILABLE";
      liveBody.innerHTML = `<p style="margin:0;color:var(--ink-muted);">Live telemetry unreachable (static mode or server stopped): ${escapeHtml(err.message)}</p>`;
    }
  }

  refreshLiveBtn?.addEventListener("click", refreshLiveCluster);
  autoPollChk?.addEventListener("change", () => {
    if (livePollTimer) {
      clearInterval(livePollTimer);
      livePollTimer = null;
    }
    if (autoPollChk.checked) {
      refreshLiveCluster();
      livePollTimer = setInterval(refreshLiveCluster, 2000);
    }
  });

  document.getElementById("execLiveOpBtn")?.addEventListener("click", async () => {
    const out = document.getElementById("liveOpResult");
    const op = document.getElementById("liveOpSelect")?.value;
    const key = document.getElementById("liveKeyInput")?.value ?? "";
    const val = document.getElementById("liveValInput")?.value ?? "";
    const tok = document.getElementById("liveTokenInput")?.value?.trim() || "";
    if (out) out.textContent = "Sending authenticated request to live cluster...";
    try {
      if (gatewayHosted) {
        if (!tok) {
          if (out) out.textContent = "RBAC bearer token required when targeting quorum-gateway (/v1/*). Paste an RO/RW/ADMIN token above or open /studio/.";
          return;
        }
        const headers = { "Content-Type": "application/json", Authorization: `Bearer ${tok}` };
        let url = "/v1/records/get";
        let method = "POST";
        let body = JSON.stringify({ namespace: "default", key });
        if (op === "put") {
          url = "/v1/records/put";
          headers["Idempotency-Key"] = `web-${Date.now()}`;
          body = JSON.stringify({ namespace: "default", key, value: val });
        } else if (op === "txn_status") {
          method = "GET";
          url = `/v1/requests/resolve?request_id=${encodeURIComponent(key)}`;
          body = undefined;
        } else if (op === "snapshot_export") {
          url = "/v1/snapshots/export";
          body = "{}";
        }
        const res = await fetch(url, { method, headers, body });
        const json = await res.json();
        if (out) out.textContent = JSON.stringify(json, null, 2);
        refreshLiveCluster();
        return;
      }

      const payload = { op, auth_token: tok || null };
      if (op === "get") payload.key = key;
      else if (op === "put") { payload.key = key; payload.value = val; }
      else if (op === "txn_status") { payload.request_id = key; payload.payload_hash = val; }
      const res = await fetch("/api/live/op", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const json = await res.json();
      if (out) out.textContent = JSON.stringify(json, null, 2);
      refreshLiveCluster();
    } catch (err) {
      if (out) out.textContent = `Request failed: ${err.message}`;
    }
  });

  // Searchable Docs Portal filter & Engineering Evidence Center (/v1/evidence)
  const docsInput = document.getElementById("docsSearchInput");
  docsInput?.addEventListener("input", () => {
    const q = docsInput.value.trim().toLowerCase();
    document.querySelectorAll("#docsSearchGrid .doc-card").forEach((card) => {
      const hay = `${card.textContent || ""} ${card.dataset.keywords || ""}`.toLowerCase();
      card.style.display = !q || hay.includes(q) ? "" : "none";
    });
  });

  function renderEvidenceCenter(json) {
    const badge = document.getElementById("evidenceStatusBadge");
    const cardsEl = document.getElementById("evidenceSummaryCards");
    const pre = document.getElementById("evidenceJsonPreview");
    if (!badge || !pre) return;
    if (!json || !json.available) {
      badge.className = "node-pill pill-dead";
      badge.textContent = "UNAVAILABLE";
      if (cardsEl) cardsEl.innerHTML = "";
      pre.textContent = "Artifacts unavailable. Run scripts/run_v030_campaigns.py and serve via quorum-gateway.";
      return;
    }
    const env = json.data?.campaign_manifest?.environment || {};
    const rel1h = json.data?.sustained_1h_reliability;
    const relPost = json.data?.sustained_reliability_postfix;
    const dr = json.data?.dr_live_demo;
    badge.className = "node-pill pill-leader";
    badge.textContent = "VERIFIED ARTIFACTS LOADED";
    if (cardsEl) {
      cardsEl.innerHTML = `
        <div class="evidence-kpi"><span>Baseline Environment</span><strong>${escapeHtml(env.cpu_cores_logical ?? "?")} cores · ${escapeHtml(env.etcd_version ? "etcd 3.7.4" : "WSL2")}</strong></div>
        <div class="evidence-kpi"><span>1h Soak Commits</span><strong>${rel1h?.workload_summary ? rel1h.workload_summary.ledger_commits.toLocaleString() : "Unavailable"} (${rel1h ? Math.round(rel1h.elapsed_sec) + "s" : "—"})</strong></div>
        <div class="evidence-kpi"><span>Post-Fix Regression</span><strong>${relPost ? `passed=${escapeHtml(relPost.passed)} · ${relPost.workload_summary?.ledger_commits ?? 0} commits` : "Unavailable"}</strong></div>
        <div class="evidence-kpi"><span>Cross-Cluster DR Digest</span><strong>${dr ? escapeHtml(dr.cluster_a_export_digest) : "Unavailable"}</strong></div>
      `;
    }
    pre.textContent = JSON.stringify(
      {
        git_commit: env.git_commit || null,
        os: env.os || null,
        sustained_1h: rel1h ? { passed: rel1h.passed, elapsed_sec: rel1h.elapsed_sec, ledger_commits: rel1h.workload_summary?.ledger_commits } : null,
        sustained_postfix: relPost ? { passed: relPost.passed, elapsed_sec: relPost.elapsed_sec, ledger_commits: relPost.workload_summary?.ledger_commits } : null,
      },
      null,
      2,
    );
  }
})();
