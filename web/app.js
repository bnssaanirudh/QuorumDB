(() => {
  "use strict";

  const SNAPSHOT_DATA = {
    replicated: {
      note: "QuorumDB uses persistent framed TCP keep-alive RPC with cached leader endpoint in Python SDK; etcd uses HTTP/1.1 JSON gateway v3.",
      quorumdb_3node: {
        write_ops_per_sec: 729.17,
        write_p50_ms: 1.375,
        read_ops_per_sec: 2548.19,
        read_p50_ms: 0.388,
        failover_commit_ms: 311.89,
      },
      etcd_3node: {
        write_ops_per_sec: 853.6,
        write_p50_ms: 1.064,
        read_ops_per_sec: 1086.8,
        read_p50_ms: 0.883,
        failover_commit_ms: 3012.74,
      },
    },
    rocksdb: {
      comparisons: [
        { cell: "10k_write_only_128b", quorumdb_median_ops_per_sec: 716256.29, rocksdb_ops_per_sec: 149093.53, quorumdb_disk_bytes: 1041682, rocksdb_disk_bytes: 229396 },
        { cell: "10k_read_only_128b", quorumdb_median_ops_per_sec: 259145.32, rocksdb_ops_per_sec: 702380.61, quorumdb_disk_bytes: 1645441, rocksdb_disk_bytes: 283098 },
        { cell: "10k_rw80_20_skew_128b", quorumdb_median_ops_per_sec: 332536.41, rocksdb_ops_per_sec: 173296.81, quorumdb_disk_bytes: 1885632, rocksdb_disk_bytes: 334050 },
        { cell: "10k_rw50_50_unif_128b", quorumdb_median_ops_per_sec: 333873.55, rocksdb_ops_per_sec: 153483.1, quorumdb_disk_bytes: 2295628, rocksdb_disk_bytes: 410376 },
        { cell: "10k_rw50_50_unif_1k", quorumdb_median_ops_per_sec: 321331.2, rocksdb_ops_per_sec: 176246.21, quorumdb_disk_bytes: 14951222, rocksdb_disk_bytes: 1880251 },
        { cell: "100k_rw80_20_skew_128b", quorumdb_median_ops_per_sec: 186125.35, rocksdb_ops_per_sec: 335399.91, quorumdb_disk_bytes: 18842235, rocksdb_disk_bytes: 2968397 },
        { cell: "100k_rw50_50_unif_128b", quorumdb_median_ops_per_sec: 198124.97, rocksdb_ops_per_sec: 265657.92, quorumdb_disk_bytes: 22940000, rocksdb_disk_bytes: 3740000 },
      ],
    },
    datasets: {
      sec: { records_ingested: 1000, elapsed_ms: 4.68, oracle_live_keys: 1007, oracle_match: true, actual_digest: "91d43fb035a29e92:ee512a3e:1007" },
      twitter1m: { ops_replayed: 1000000, gets: 994331, puts: 5669, elapsed_sec: 0.4456, ops_per_sec: 2244033, oracle_match: true, actual_digest: "35ae3a99be089ae9:a102efa1:4026" },
      live_demo: { sec_records_imported: 200, initial_election_ms: 274.87, failover_request_id_resolved_ms: 317.08, snapshot_digest: "bc9b9eb7:212", snapshot_restore_match: true },
    },
    campaign: {
      note: "Equal 8,400-event budget across 30 seeds x 6 mutant families (180 runs/strategy). Null result reported transparently per Spec §1.19.",
      summaries: [
        { strategy: "random", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 66, held_out_detection_runs: 15, median_events_to_detection: 1540 },
        { strategy: "coverage_guided", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 61, held_out_detection_runs: 13, median_events_to_detection: 2100 },
        { strategy: "semantic_obligation_eq1_1", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 61, held_out_detection_runs: 14, median_events_to_detection: 2520 },
      ],
    },
    releaseReportMarkdown: `# QuorumDB Evaluation Report (v0.2.0)
Platform: WSL2 Ubuntu (ext4), Rust 1.100.1 (--locked), RocksDB 9.11.2, etcd 3.7.4.

- Clean-clone verification: 29/29 workspace tests passing (0 failed)
- Replicated 3-node (Keep-Alive + PeerPool): 729.17 writes/s, 2,548.19 reads/s, 311.89ms failover
- etcd 3.7.4 HTTP gateway: 853.6 writes/s, 1,086.8 reads/s, 3,012.74ms failover
- SEC EDGAR Live Demo: 200 filings imported, leader killed & resolved Commit(seq=11), snapshot bc9b9eb7:212 matched
- Release SHA-256: 2cfa9a8c3cf7cec5f51a1e291fd5f7bcf2b31139fb7b7cffb86d4af8b2a2d11a`,
  };

  let liveData = SNAPSHOT_DATA;

  async function syncOverviewApi() {
    try {
      const res = await fetch("/api/overview", { cache: "no-store" });
      if (!res.ok) return;
      const payload = await res.json();
      if (payload && payload.replicated && payload.rocksdb) {
        liveData = { ...SNAPSHOT_DATA, ...payload };
        logTrace("Loaded live artifact JSON from /api/overview.");
        renderExplorer(document.querySelector(".exp-tab.active")?.dataset.tab || "replicated");
      }
    } catch {
      // Static file:// preview uses embedded verified snapshots.
    }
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
  logTrace("QuorumDB learning guide ready (v0.2.0 · safe Rust).");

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
  const wireTabs = Array.from(document.querySelectorAll(".r-tab"));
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
    row.innerHTML = `<span class="${tagCls}">${tag}</span>${text}`;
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
    { name: "SkipFsyncOnWalAppend", status: "Caught (5/6 family)", inv: "linearizability_state_mismatch", desc: "Skips durable flush before replying OK, causing acknowledged data to vanish after crash recovery." },
    { name: "CommitFromPreviousTermDirectly", status: "0 / 30 Seeds (Honest Null)", inv: "figure_8_commit_safety", desc: "Models Raft's Figure 8 corner case; required a deeper multi-term split schedule not reached in 8,400 events." },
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
    if (tab === "replicated") {
      const q = liveData.replicated.quorumdb_3node;
      const e = liveData.replicated.etcd_3node;
      const maxW = Math.max(q.write_ops_per_sec, e.write_ops_per_sec);
      const maxR = Math.max(q.read_ops_per_sec, e.read_ops_per_sec);
      const maxF = Math.max(q.failover_commit_ms, e.failover_commit_ms);

      explorerBody.innerHTML = `
        <p style="margin-top:0;color:var(--ink-muted);font-size:13.5px;">${liveData.replicated.note}</p>
        <div class="chart-row">
          <div class="chart-label"><span>3-Node Writes/sec (higher is better)</span><span>QuorumDB: ${q.write_ops_per_sec} ops/s (${q.write_p50_ms}ms) · etcd 3.7.4: ${e.write_ops_per_sec} ops/s</span></div>
          <div class="bar-track"><div class="bar-q" data-w="${(q.write_ops_per_sec / maxW) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-base" data-w="${(e.write_ops_per_sec / maxW) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>3-Node Linearizable Reads/sec (higher is better)</span><span>QuorumDB: ${q.read_ops_per_sec} ops/s (${q.read_p50_ms}ms) · etcd 3.7.4: ${e.read_ops_per_sec} ops/s</span></div>
          <div class="bar-track"><div class="bar-q" data-w="${(q.read_ops_per_sec / maxR) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-base" data-w="${(e.read_ops_per_sec / maxR) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>Failover Recovery Latency (lower is faster)</span><span>QuorumDB: ${q.failover_commit_ms} ms · etcd 3.7.4: ${e.failover_commit_ms} ms</span></div>
          <div class="bar-track"><div class="bar-q" data-w="${(q.failover_commit_ms / maxF) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-base" data-w="${(e.failover_commit_ms / maxF) * 100}%"></div></div>
        </div>
      `;
      animateBars();
    } else if (tab === "rocksdb") {
      const rows = liveData.rocksdb.comparisons
        .map((r) => {
          const maxV = Math.max(r.quorumdb_median_ops_per_sec, r.rocksdb_ops_per_sec);
          return `
            <div class="chart-row">
              <div class="chart-label"><span>${r.cell}</span><span>QuorumDB: ${Math.round(r.quorumdb_median_ops_per_sec).toLocaleString()} ops/s · RocksDB 9.11.2: ${Math.round(r.rocksdb_ops_per_sec).toLocaleString()} ops/s</span></div>
              <div class="bar-track"><div class="bar-q" data-w="${(r.quorumdb_median_ops_per_sec / maxV) * 100}%"></div></div>
              <div class="bar-track"><div class="bar-base" data-w="${(r.rocksdb_ops_per_sec / maxV) * 100}%"></div></div>
            </div>
          `;
        })
        .join("");
      explorerBody.innerHTML = `<p style="margin-top:0;color:var(--ink-muted);font-size:13.5px;">Equal sync=true durability on WSL2 ext4. RocksDB leads on 100k steady-state, read-only cache hits, and disk compression (~6× smaller).</p>${rows}`;
      animateBars();
    } else if (tab === "datasets") {
      const { sec, twitter1m, live_demo } = liveData.datasets;
      explorerBody.innerHTML = `
        <table class="data-table">
          <thead><tr><th>Real Workload</th><th>Volume</th><th>Speed</th><th>Oracle Proof</th></tr></thead>
          <tbody>
            <tr><td>SEC EDGAR Submissions</td><td>${sec.records_ingested.toLocaleString()} filings</td><td>${sec.elapsed_ms.toFixed(2)} ms</td><td><code>match=${sec.oracle_match}</code></td></tr>
            <tr><td>Twitter Trace (cluster026)</td><td>${twitter1m.ops_replayed.toLocaleString()} ops</td><td>${Math.round(twitter1m.ops_per_sec).toLocaleString()} ops/s (${twitter1m.elapsed_sec.toFixed(3)}s)</td><td><code>match=${twitter1m.oracle_match}</code></td></tr>
            <tr><td>Live SEC Failover Demo</td><td>${live_demo.sec_records_imported} filings · 2 clusters</td><td>${live_demo.failover_request_id_resolved_ms} ms failover</td><td><code>digest=${live_demo.snapshot_digest}</code></td></tr>
          </tbody>
        </table>
      `;
    } else {
      const rows = liveData.campaign.summaries
        .map(
          (s) => `
          <tr>
            <td><code>${s.strategy}</code></td>
            <td>${s.distinct_mutant_families_detected} / ${s.total_mutant_families}</td>
            <td>${s.dev_detection_runs} dev / ${s.held_out_detection_runs} held-out</td>
            <td>${s.median_events_to_detection.toLocaleString()} events</td>
          </tr>`
        )
        .join("");
      explorerBody.innerHTML = `
        <p style="margin-top:0;color:#fbbf24;font-size:13.5px;">${liveData.campaign.note}</p>
        <table class="data-table">
          <thead><tr><th>Strategy</th><th>Bug Families Caught</th><th>Detections (180 runs)</th><th>Median Events</th></tr></thead>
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
      "Release Archive: quorumdb-v0.2.0-linux-x86_64.tar.gz",
      `<pre>File:    artifacts/quorumdb-v0.2.0-linux-x86_64.tar.gz
SHA-256: 2cfa9a8c3cf7cec5f51a1e291fd5f7bcf2b31139fb7b7cffb86d4af8b2a2d11a
Verify:  sha256sum -c artifacts/quorumdb-v0.2.0-linux-x86_64.tar.gz.sha256</pre>`
    );
  });

  document.getElementById("openReportBtn")?.addEventListener("click", () => {
    showModal("Evaluation Report (v0.2.0)", `<pre>${liveData.releaseReportMarkdown}</pre>`);
  });
})();
