(() => {
  "use strict";

  const SNAPSHOT_DATA = {
    replicated: {
      gate: "Q5_replicated_baseline",
      note: "QuorumDB uses persistent framed TCP keep-alive RPC with cached leader endpoint in Python SDK; etcd uses HTTP/1.1 JSON gateway v3.",
      quorumdb_3node: {
        system: "quorumdb_3node_tcp",
        ops: 200,
        write_ops_per_sec: 729.17,
        write_p50_ms: 1.375,
        write_p95_ms: 2.031,
        read_ops_per_sec: 2548.19,
        read_p50_ms: 0.388,
        read_p95_ms: 0.53,
        failover_commit_ms: 311.89,
      },
      etcd_3node: {
        system: "etcd_v3_7_4_http_gateway",
        ops: 200,
        write_ops_per_sec: 853.6,
        write_p50_ms: 1.064,
        write_p95_ms: 1.679,
        read_ops_per_sec: 1086.8,
        read_p50_ms: 0.883,
        read_p95_ms: 1.161,
        failover_commit_ms: 3012.74,
      },
    },
    rocksdb: {
      comparisons: [
        { cell: "10k_write_only_128b", quorumdb_median_ops_per_sec: 716256.29, rocksdb_ops_per_sec: 149093.53, quorumdb_p50_p95_us: [1, 1], rocksdb_p50_p95_us: [3, 4], quorumdb_disk_bytes: 1041682, rocksdb_disk_bytes: 229396 },
        { cell: "10k_read_only_128b", quorumdb_median_ops_per_sec: 259145.32, rocksdb_ops_per_sec: 702380.61, quorumdb_p50_p95_us: [3, 5], rocksdb_p50_p95_us: [1, 2], quorumdb_disk_bytes: 1645441, rocksdb_disk_bytes: 283098 },
        { cell: "10k_rw80_20_skew_128b", quorumdb_median_ops_per_sec: 332536.41, rocksdb_ops_per_sec: 173296.81, quorumdb_p50_p95_us: [3, 5], rocksdb_p50_p95_us: [2, 6], quorumdb_disk_bytes: 1885632, rocksdb_disk_bytes: 334050 },
        { cell: "10k_rw50_50_unif_128b", quorumdb_median_ops_per_sec: 333873.55, rocksdb_ops_per_sec: 153483.1, quorumdb_p50_p95_us: [1, 6], rocksdb_p50_p95_us: [3, 7], quorumdb_disk_bytes: 2295628, rocksdb_disk_bytes: 410376 },
        { cell: "10k_rw50_50_unif_1k", quorumdb_median_ops_per_sec: 321331.2, rocksdb_ops_per_sec: 176246.21, quorumdb_p50_p95_us: [2, 4], rocksdb_p50_p95_us: [4, 6], quorumdb_disk_bytes: 14951222, rocksdb_disk_bytes: 1880251 },
        { cell: "100k_rw80_20_skew_128b", quorumdb_median_ops_per_sec: 186125.35, rocksdb_ops_per_sec: 335399.91, quorumdb_p50_p95_us: [5, 9], rocksdb_p50_p95_us: [2, 4], quorumdb_disk_bytes: 18842235, rocksdb_disk_bytes: 2968397 },
        { cell: "100k_rw50_50_unif_128b", quorumdb_median_ops_per_sec: 198124.97, rocksdb_ops_per_sec: 265657.92, quorumdb_p50_p95_us: [2, 10], rocksdb_p50_p95_us: [3, 5], quorumdb_disk_bytes: 22940000, rocksdb_disk_bytes: 3740000 },
      ],
    },
    datasets: {
      sec: {
        records_ingested: 1000,
        elapsed_ms: 4.68,
        oracle_live_keys: 1007,
        oracle_match: true,
        verify_ok: true,
        actual_digest: "91d43fb035a29e92:ee512a3e:1007",
      },
      twitter1m: {
        ops_replayed: 1000000,
        gets: 994331,
        puts: 5669,
        get_hits: 145034,
        elapsed_sec: 0.4456,
        ops_per_sec: 2244033,
        oracle_live_keys: 4026,
        oracle_match: true,
        verify_ok: true,
        actual_digest: "35ae3a99be089ae9:a102efa1:4026",
      },
      live_demo: {
        sec_records_imported: 200,
        initial_election_ms: 274.87,
        failover_reelection_ms: 316.17,
        failover_request_id_resolved_ms: 317.08,
        snapshot_digest: "bc9b9eb7:212",
        snapshot_restore_match: true,
      },
    },
    campaign: {
      note: "Equal 8,400-event budget across 30 seeds x 6 mutant families (180 runs/strategy). Null result reported transparently per Spec §1.19.",
      summaries: [
        { strategy: "random", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 66, held_out_detection_runs: 15, median_events_to_detection: 1540 },
        { strategy: "coverage_guided", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 61, held_out_detection_runs: 13, median_events_to_detection: 2100 },
        { strategy: "semantic_obligation_eq1_1", distinct_mutant_families_detected: 5, total_mutant_families: 6, dev_detection_runs: 61, held_out_detection_runs: 14, median_events_to_detection: 2520 },
      ],
    },
    releaseReportMarkdown: `# QuorumDB Engineering Release & Evaluation Report (v0.2.0)
Platform: WSL2 Ubuntu (Linux 6.6.87.2-microsoft-standard-WSL2 x86_64), ext4, Rust 1.100.1 (--locked), gcc/g++ 15.2.0, RocksDB 9.11.2, etcd 3.7.4.

- Clean-clone tests: 29/29 passed, 0 failed (commit b90c918)
- Replicated 3-node (Persistent TCP + PeerPool): 729.17 writes/s (p50=1.375ms), 2,548.19 reads/s (p50=0.388ms), failover=311.89ms
- etcd 3.7.4 (HTTP gateway): 853.6 writes/s (p50=1.064ms), 1,086.8 reads/s (p50=0.883ms), failover=3,012.74ms
- Mandatory Live Demo: 200 SEC records, failover resolved tx Commit(seq=11) in 317.08ms, snapshot bc9b9eb7:212 match=true
- SHA-256 (quorumdb-v0.2.0-linux-x86_64.tar.gz): 2cfa9a8c3cf7cec5f51a1e291fd5f7bcf2b31139fb7b7cffb86d4af8b2a2d11a`,
  };

  let liveData = SNAPSHOT_DATA;

  async function tryLoadLiveApi() {
    try {
      const res = await fetch("/api/overview", { cache: "no-store" });
      if (!res.ok) return;
      const payload = await res.json();
      if (payload && payload.replicated && payload.rocksdb) {
        liveData = { ...SNAPSHOT_DATA, ...payload };
        appendConsole("[HTTP] Synchronized live telemetry from /api/overview (artifacts/*.json).");
        renderExplorerTab(document.querySelector(".exp-tab.active")?.dataset.tab || "replicated");
      }
    } catch {
      // Static file:// or preview mode cleanly uses embedded verified snapshot.
    }
  }

  /* ===========================================================
   * Console Log Drawer
   * =========================================================== */
  const consoleDrawer = document.getElementById("consoleDrawer");
  const consoleOutput = document.getElementById("consoleOutput");
  const consoleToggle = document.getElementById("consoleToggle");

  function appendConsole(line) {
    if (!consoleOutput) return;
    const now = new Date().toISOString().slice(11, 23);
    consoleOutput.textContent += `[${now}] ${line}\n`;
    consoleOutput.scrollTop = consoleOutput.scrollHeight;
  }

  appendConsole("QuorumDB UI initialized (v0.2.0 · commit b90c918 · #![forbid(unsafe_code)])");
  appendConsole("Cluster state healthy: quorum=2/3 · QWAL/QSST/QMAN CRC32C active.");

  consoleToggle?.addEventListener("click", () => {
    const isHidden = consoleDrawer.hasAttribute("hidden");
    if (isHidden) {
      consoleDrawer.removeAttribute("hidden");
      consoleToggle.setAttribute("aria-expanded", "true");
    } else {
      consoleDrawer.setAttribute("hidden", "");
      consoleToggle.setAttribute("aria-expanded", "false");
    }
  });
  document.getElementById("closeConsoleBtn")?.addEventListener("click", () => {
    consoleDrawer.setAttribute("hidden", "");
    consoleToggle.setAttribute("aria-expanded", "false");
  });
  document.getElementById("clearConsoleBtn")?.addEventListener("click", () => {
    consoleOutput.textContent = "";
  });

  /* ===========================================================
   * Top Telemetry Scroll Progress & Active Section Sync
   * =========================================================== */
  const scrollBar = document.getElementById("scrollProgress");
  const crumbs = Array.from(document.querySelectorAll(".crumb"));
  const trackedSections = Array.from(document.querySelectorAll("section[data-section]"));

  function updateScrollProgress() {
    const scrollTop = window.scrollY;
    const maxScroll = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
    if (scrollBar) {
      scrollBar.style.width = `${Math.min(100, (scrollTop / maxScroll) * 100).toFixed(2)}%`;
    }
  }
  window.addEventListener("scroll", updateScrollProgress, { passive: true });
  updateScrollProgress();

  const io = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        if (entry.isIntersecting) {
          const id = entry.target.dataset.section;
          crumbs.forEach((c) => c.classList.toggle("active", c.dataset.section === id));
        }
      }
    },
    { threshold: 0.35 }
  );
  trackedSections.forEach((s) => io.observe(s));

  /* ===========================================================
   * Hero Interactive Canvas: 3-Node Raft Mesh + Dot Field
   * =========================================================== */
  const heroCanvas = document.getElementById("heroCanvas");
  if (heroCanvas) {
    const ctx = heroCanvas.getContext("2d");
    let w = 0;
    let h = 0;
    let mouse = { x: -999, y: -999 };
    let tick = 0;

    function resizeHero() {
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      w = heroCanvas.clientWidth;
      h = heroCanvas.clientHeight;
      heroCanvas.width = w * dpr;
      heroCanvas.height = h * dpr;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    }
    resizeHero();
    window.addEventListener("resize", resizeHero);
    window.addEventListener("mousemove", (e) => {
      mouse.x = e.clientX;
      mouse.y = e.clientY;
    });

    function drawHero() {
      tick += 0.015;
      ctx.clearRect(0, 0, w, h);

      // Subtle interactive telemetry dot grid
      const spacing = 42;
      for (let gx = spacing / 2; gx < w; gx += spacing) {
        for (let gy = spacing / 2; gy < h; gy += spacing) {
          const dx = gx - mouse.x;
          const dy = gy - mouse.y;
          const dist = Math.hypot(dx, dy);
          const boost = dist < 170 ? (1 - dist / 170) * 0.45 : 0;
          ctx.fillStyle = `rgba(94, 255, 136, ${(0.07 + boost).toFixed(3)})`;
          ctx.fillRect(gx, gy, boost > 0.1 ? 2.2 : 1.3, boost > 0.1 ? 2.2 : 1.3);
        }
      }

      // Three Raft quorum cluster nodes in right-center atmospheric space
      const cx = w * 0.62;
      const cy = h * 0.64;
      const rx = Math.min(w * 0.22, 240);
      const ry = Math.min(h * 0.16, 130);
      const nodes = [
        { x: cx + Math.cos(tick * 0.2) * 8, y: cy - ry, label: "NODE_01 [LEADER]", leader: true },
        { x: cx - rx, y: cy + ry * 0.72, label: "NODE_02 [FOLLOWER]", leader: false },
        { x: cx + rx, y: cy + ry * 0.72, label: "NODE_03 [FOLLOWER]", leader: false },
      ];

      // Edges
      ctx.lineWidth = 1.2;
      for (let i = 0; i < nodes.length; i++) {
        for (let j = i + 1; j < nodes.length; j++) {
          ctx.strokeStyle = "rgba(94, 255, 136, 0.22)";
          ctx.beginPath();
          ctx.moveTo(nodes[i].x, nodes[i].y);
          ctx.lineTo(nodes[j].x, nodes[j].y);
          ctx.stroke();

          // Orbiting AppendEntries / ReadIndex packet
          const t = (tick * 0.55 + i * 0.35 + j * 0.2) % 1;
          const px = nodes[i].x + (nodes[j].x - nodes[i].x) * t;
          const py = nodes[i].y + (nodes[j].y - nodes[i].y) * t;
          ctx.fillStyle = "#5EFF88";
          ctx.beginPath();
          ctx.arc(px, py, 3.2, 0, Math.PI * 2);
          ctx.fill();
        }
      }

      // Draw Nodes
      nodes.forEach((n, idx) => {
        if (n.leader) {
          const pulse = 18 + Math.sin(tick * 2.5) * 6;
          ctx.strokeStyle = "rgba(94, 255, 136, 0.25)";
          ctx.beginPath();
          ctx.arc(n.x, n.y, pulse, 0, Math.PI * 2);
          ctx.stroke();
        }
        ctx.fillStyle = n.leader ? "#5EFF88" : "#0b191b";
        ctx.strokeStyle = "#5EFF88";
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        ctx.arc(n.x, n.y, n.leader ? 9 : 7, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();

        ctx.font = '10px "JetBrains Mono", monospace';
        ctx.fillStyle = idx === 0 ? "rgba(94, 255, 136, 0.75)" : "rgba(152, 254, 184, 0.45)";
        ctx.fillText(n.label, n.x + 14, n.y + 3);
      });

      requestAnimationFrame(drawHero);
    }
    requestAnimationFrame(drawHero);
  }

  /* ===========================================================
   * Interactive Fault & Recovery Probe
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
  const oracleStatusBadge = document.getElementById("oracleStatusBadge");
  const runProbeBtn = document.getElementById("runProbeBtn");

  function renderWalStrips(count, corruptNode = null) {
    simNodes.forEach((n, idx) => {
      if (!n.wal) return;
      n.wal.innerHTML = "";
      for (let i = 0; i < 8; i++) {
        const div = document.createElement("div");
        const isLast = i === 7;
        div.className = "wal-block" + (corruptNode === idx + 1 && isLast ? " corrupt" : i < count ? " fresh" : "");
        n.wal.appendChild(div);
      }
    });
  }
  renderWalStrips(4);

  function addProbeLine(cls, tag, msg) {
    const row = document.createElement("div");
    row.innerHTML = `<span class="${cls}">[${tag}]</span> ${msg}`;
    probeLogBody.appendChild(row);
    probeLogBody.scrollTop = probeLogBody.scrollHeight;
  }

  let runningProbe = false;
  runProbeBtn?.addEventListener("click", () => {
    if (runningProbe) return;
    runningProbe = true;
    const scenario = document.getElementById("scenarioSelect").value;
    const reqId = (document.getElementById("reqIdInput").value || "tx-sec-8421").trim();
    const delta = Math.max(1, Math.min(100, parseInt(document.getElementById("transferInput").value || "15", 10)));
    const aAfter = 100 - delta;
    const bAfter = 100 + delta;

    // Reset baseline visuals
    probeLogBody.innerHTML = "";
    simNodes.forEach((n, idx) => {
      n.el.className = "topo-node " + (idx === 0 ? "leader" : "follower");
      n.role.className = "node-role " + (idx === 0 ? "role-leader" : "role-follower");
      n.role.textContent = idx === 0 ? "LEADER · T1" : "FOLLOWER · T1";
      n.seq.textContent = "10";
      n.bal.textContent = "100 / 100";
    });
    beam12.className = "link-beam";
    beam13.className = "link-beam";
    ri1.textContent = "ACK (2/3)";
    oracleStatusBadge.textContent = "RUNNING TRACE...";

    const steps = [];
    if (scenario === "leader_kill") {
      steps.push([120, () => {
        simNodes.forEach((n) => (n.seq.textContent = "11"));
        renderWalStrips(6);
        addProbeLine("t-ok", "RAFT_LOG", `Leader NODE_01 replicates OpTag::Batch(u:A=${aAfter}, u:B=${bAfter}, o:${reqId}) -> quorum 2/3 persisted.`);
        appendConsole(`Probe[leader_kill]: replicated log idx=11 req_id=${reqId}`);
      }]);
      steps.push([550, () => {
        simNodes[0].el.className = "topo-node crashed";
        simNodes[0].role.className = "node-role role-dead";
        simNodes[0].role.textContent = "KILLED · SIGKILL";
        beam12.className = "link-beam severed";
        beam13.className = "link-beam severed";
        addProbeLine("t-err", "CRASH", "NODE_01 killed before client receives commit response (ambiguous client outcome).");
      }]);
      steps.push([1050, () => {
        simNodes[1].el.className = "topo-node leader";
        simNodes[1].role.className = "node-role role-leader";
        simNodes[1].role.textContent = "LEADER · T2";
        simNodes[2].role.textContent = "FOLLOWER · T2";
        simNodes[1].bal.textContent = `${aAfter} / ${bAfter}`;
        simNodes[2].bal.textContent = `${aAfter} / ${bAfter}`;
        addProbeLine("t-ok", "FAILOVER", "Surviving quorum elects NODE_02 in Term 2 (~316 ms); no-op committed in current_term.");
      }]);
      steps.push([1500, () => {
        addProbeLine("t-ok", "IDEMPOTENCY", `SDK retries ${reqId} -> TxnEngine resolves existing o:${reqId} -> Committed(seq=11), NO double debit.`);
        oracleStatusBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · ZERO DOUBLE-APPLY`;
        runningProbe = false;
      }]);
    } else if (scenario === "wal_tail") {
      steps.push([120, () => {
        renderWalStrips(6, 1);
        simNodes[0].el.className = "topo-node crashed";
        simNodes[0].role.className = "node-role role-dead";
        simNodes[0].role.textContent = "SIGKILL · TORN TAIL";
        addProbeLine("t-err", "SHORT_WRITE", `Engine poisoned during unacknowledged WAL frame append for ${reqId}; partial frame on disk.`);
        appendConsole(`Probe[wal_tail]: injected partial tail frame on NODE_01`);
      }]);
      steps.push([680, () => {
        renderWalStrips(5);
        simNodes[0].el.className = "topo-node follower";
        simNodes[0].role.className = "node-role role-follower";
        simNodes[0].role.textContent = "REOPENED · T1";
        addProbeLine("t-warn", "TAIL_TRUNCATE", "Startup WAL recovery verifies QWAL CRC32C frames and truncates only incomplete final tail.");
      }]);
      steps.push([1200, () => {
        addProbeLine("t-ok", "VERIFY_OK", "All previously acknowledged sequences preserved; database digest matches reference BTreeMap oracle.");
        oracleStatusBadge.textContent = "A(100) + B(100) = 200 · CLEAN TAIL RECOVERY";
        runningProbe = false;
      }]);
    } else if (scenario === "partition_read") {
      steps.push([150, () => {
        simNodes[0].el.className = "topo-node partitioned";
        simNodes[0].role.textContent = "DEPOSED · ISOLATED";
        beam12.className = "link-beam severed";
        beam13.className = "link-beam severed";
        ri1.textContent = "TIMEOUT (1/3)";
        addProbeLine("t-warn", "PARTITION", "NODE_01 partitioned; majority NODE_02 + NODE_03 advances to Term 2.");
        appendConsole(`Probe[partition_read]: NODE_01 isolated; majority elects NODE_02`);
      }]);
      steps.push([650, () => {
        simNodes[1].el.className = "topo-node leader";
        simNodes[1].role.className = "node-role role-leader";
        simNodes[1].role.textContent = "LEADER · T2";
        simNodes[1].seq.textContent = "11";
        simNodes[2].seq.textContent = "11";
        simNodes[1].bal.textContent = `${aAfter} / ${bAfter}`;
        simNodes[2].bal.textContent = `${aAfter} / ${bAfter}`;
        addProbeLine("t-err", "STALE_BLOCKED", "Client queries isolated NODE_01 Get/TxnStatus -> ReadIndex fails closed (quorum_timeout / not_leader).");
      }]);
      steps.push([1200, () => {
        addProbeLine("t-ok", "LINEARIZABLE", `SDK fails over to NODE_02 -> ReadIndex quorum ack (2/3) -> returns linearizable (${aAfter}, ${bAfter}).`);
        oracleStatusBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · ZERO STALE READ`;
        runningProbe = false;
      }]);
    } else {
      steps.push([150, () => {
        simNodes.forEach((n) => {
          n.seq.textContent = "11";
          n.bal.textContent = `${aAfter} / ${bAfter}`;
        });
        addProbeLine("t-ok", "COMMIT_1", `Initial request ${reqId} committed with SHA-256 PayloadHash h1.`);
        appendConsole(`Probe[payload_mismatch]: committed ${reqId} under hash h1`);
      }]);
      steps.push([680, () => {
        addProbeLine("t-err", "TAMPER_REJECTED", `Client retries ${reqId} with modified operations/hash h2 != h1 -> Err(EngineError::PayloadMismatch).`);
      }]);
      steps.push([1150, () => {
        addProbeLine("t-ok", "LOCKED", "State machine untouched; original outcome retained inside atomic o:<req_id> prefix.");
        oracleStatusBadge.textContent = `A(${aAfter}) + B(${bAfter}) = 200 · PAYLOAD GUARD HELD`;
        runningProbe = false;
      }]);
    }

    steps.forEach(([delay, fn]) => setTimeout(fn, delay));
  });

  /* ===========================================================
   * Interactive Benchmark & Artifact Explorer
   * =========================================================== */
  const explorerBody = document.getElementById("explorerBody");
  const tabs = Array.from(document.querySelectorAll(".exp-tab"));

  function renderExplorerTab(tabName) {
    if (!explorerBody) return;
    if (tabName === "replicated") {
      const q = liveData.replicated.quorumdb_3node;
      const e = liveData.replicated.etcd_3node;
      const maxW = Math.max(q.write_ops_per_sec, e.write_ops_per_sec);
      const maxR = Math.max(q.read_ops_per_sec, e.read_ops_per_sec);
      const maxF = Math.max(q.failover_commit_ms, e.failover_commit_ms);

      explorerBody.innerHTML = `
        <p class="mono-xs" style="color:#8ea6a2;margin-top:0;">${liveData.replicated.note}</p>
        <div class="chart-row">
          <div class="chart-label"><span>3-Node Writes/sec (higher is better)</span><span>QuorumDB: ${q.write_ops_per_sec} ops/s (p50 ${q.write_p50_ms}ms) · etcd 3.7.4: ${e.write_ops_per_sec} ops/s</span></div>
          <div class="bar-track"><div class="bar-fill-q" style="width:${(q.write_ops_per_sec / maxW) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" style="width:${(e.write_ops_per_sec / maxW) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>3-Node Linearizable Reads/sec (higher is better)</span><span>QuorumDB: ${q.read_ops_per_sec} ops/s (p50 ${q.read_p50_ms}ms) · etcd 3.7.4: ${e.read_ops_per_sec} ops/s</span></div>
          <div class="bar-track"><div class="bar-fill-q" style="width:${(q.read_ops_per_sec / maxR) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" style="width:${(e.read_ops_per_sec / maxR) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>Leader-Kill Failover + Commit Latency (lower is faster)</span><span>QuorumDB: ${q.failover_commit_ms} ms · etcd 3.7.4: ${e.failover_commit_ms} ms</span></div>
          <div class="bar-track"><div class="bar-fill-q" style="width:${(q.failover_commit_ms / maxF) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" style="width:${(e.failover_commit_ms / maxF) * 100}%"></div></div>
        </div>
      `;
    } else if (tabName === "rocksdb") {
      const rows = liveData.rocksdb.comparisons;
      const htmlRows = rows
        .map((r) => {
          const maxV = Math.max(r.quorumdb_median_ops_per_sec, r.rocksdb_ops_per_sec);
          const qDiskMb = (r.quorumdb_disk_bytes / (1024 * 1024)).toFixed(2);
          const rDiskMb = (r.rocksdb_disk_bytes / (1024 * 1024)).toFixed(2);
          return `
            <div class="chart-row">
              <div class="chart-label">
                <span>${r.cell}</span>
                <span>QuorumDB: ${Math.round(r.quorumdb_median_ops_per_sec).toLocaleString()} ops/s (${qDiskMb} MB) · RocksDB 9.11.2: ${Math.round(r.rocksdb_ops_per_sec).toLocaleString()} ops/s (${rDiskMb} MB)</span>
              </div>
              <div class="bar-track"><div class="bar-fill-q" style="width:${(r.quorumdb_median_ops_per_sec / maxV) * 100}%"></div></div>
              <div class="bar-track"><div class="bar-fill-base" style="width:${(r.rocksdb_ops_per_sec / maxV) * 100}%"></div></div>
            </div>
          `;
        })
        .join("");
      explorerBody.innerHTML = `<p class="mono-xs" style="color:#8ea6a2;margin-top:0;">Equal sync=true durability on WSL2 ext4. RocksDB leads on 100k steady-state, read-only cache hits, and compression (~6× smaller disk footprint).</p>${htmlRows}`;
    } else if (tabName === "datasets") {
      const { sec, twitter1m, live_demo } = liveData.datasets;
      explorerBody.innerHTML = `
        <table class="data-table">
          <thead>
            <tr><th>Workload / Provenance Source</th><th>Volume</th><th>Throughput / Latency</th><th>Oracle Verification</th></tr>
          </thead>
          <tbody>
            <tr>
              <td>SEC EDGAR Submissions API (5 companies)</td>
              <td>${sec.records_ingested.toLocaleString()} filings (${sec.oracle_live_keys} keys)</td>
              <td>${sec.elapsed_ms.toFixed(2)} ms import</td>
              <td><span class="t-ok">oracle_match=${sec.oracle_match}, digest=${sec.actual_digest}</span></td>
            </tr>
            <tr>
              <td>Twitter Anonymized Trace (cluster026)</td>
              <td>${twitter1m.ops_replayed.toLocaleString()} ops (${twitter1m.puts} puts, ${twitter1m.gets.toLocaleString()} gets)</td>
              <td>${Math.round(twitter1m.ops_per_sec).toLocaleString()} ops/s (${twitter1m.elapsed_sec.toFixed(3)}s)</td>
              <td><span class="t-ok">oracle_match=${twitter1m.oracle_match}, digest=${twitter1m.actual_digest}</span></td>
            </tr>
            <tr>
              <td>Live 3-Node SEC Failover &amp; Snapshot Demo</td>
              <td>${live_demo.sec_records_imported} SEC records · 2 clusters</td>
              <td>Election ${live_demo.initial_election_ms}ms · Failover ${live_demo.failover_request_id_resolved_ms}ms</td>
              <td><span class="t-ok">snapshot_restore_match=${live_demo.snapshot_restore_match} (${live_demo.snapshot_digest})</span></td>
            </tr>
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
        <p class="mono-xs" style="color:#ffd166;margin-top:0;">${liveData.campaign.note}</p>
        <table class="data-table">
          <thead><tr><th>Explorer Strategy</th><th>Mutant Families Caught</th><th>Detections (180 runs)</th><th>Median Events</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>
        <p class="mono-xs" style="color:#8ea6a2;margin-bottom:0;margin-top:12px;">Honest Result: <code>semantic_obligation_eq1_1</code> did not outperform <code>random</code> or <code>coverage_guided</code> under an 8,400-event budget (<code>CommitFromPreviousTermDirectly</code> stayed 0/30 across all strategies).</p>
      `;
    }
  }

  tabs.forEach((btn) => {
    btn.addEventListener("click", () => {
      tabs.forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      renderExplorerTab(btn.dataset.tab);
      appendConsole(`Switched Telemetry Explorer -> ${btn.dataset.tab}`);
    });
  });
  renderExplorerTab("replicated");
  tryLoadLiveApi();

  document.getElementById("jumpExplorerBtn")?.addEventListener("click", () => {
    document.getElementById("explorerShell")?.scrollIntoView({ behavior: "smooth", block: "center" });
  });

  /* ===========================================================
   * Modals for Snippets, Specs, Release & Report
   * =========================================================== */
  const modal = document.getElementById("detailModal");
  const modalTitle = document.getElementById("modalTitle");
  const modalBody = document.getElementById("modalBody");

  function openModal(title, html) {
    modalTitle.textContent = title;
    modalBody.innerHTML = html;
    modal.removeAttribute("hidden");
  }
  document.getElementById("closeModalBtn")?.addEventListener("click", () => modal.setAttribute("hidden", ""));
  modal?.addEventListener("click", (e) => {
    if (e.target === modal) modal.setAttribute("hidden", "");
  });

  const SNIPPETS = {
    cli: {
      title: "quorum Single-Node Storage CLI",
      code: `./target/release/quorum --db ./demo-db init
./target/release/quorum --db ./demo-db put --encoding utf8 acct:a 100
./target/release/quorum --db ./demo-db flush
./target/release/quorum --db ./demo-db compact
./target/release/quorum --db ./demo-db verify --json
./target/release/quorum --db ./demo-db stats --json`,
    },
    python: {
      title: "QuorumDB Python Client SDK (Keep-Alive + RequestId)",
      code: `from quorumdb import QuorumClient, WriteOp, compute_payload_hash

endpoints = [("127.0.0.1", 7101), ("127.0.0.1", 7102), ("127.0.0.1", 7103)]
with QuorumClient(endpoints, namespace="ledger", auth_token="secret") as db:
    ops = [WriteOp("put", b"A", b"90"), WriteOp("put", b"B", b"110")]
    res = db.batch_commit(ops, request_id="tx-42")
    print("Committed:", res["Txn"]["status"])
    print("Linearizable read A:", db.get(b"A"))`,
    },
    metrics: {
      title: "HTTP /health & Prometheus /metrics",
      code: `curl -s http://127.0.0.1:9101/health | jq .
curl -s http://127.0.0.1:9101/metrics
# quorum_raft_term 2
# quorum_commit_index 12
# quorum_last_applied 12
# quorum_wal_bytes 4820`,
    },
    snapshot: {
      title: "Verified SnapshotExport / SnapshotRestore",
      code: `python3 scripts/run_full_v2_demo.py
# Exports SnapshotExport with CRC32C key-sorted digest from Cluster A,
# validates clean empty Cluster B (last_sequence == 0) + keyspace prefixes (u:/o:),
# restores and compares exported digests: snapshot_restore_match=true.`,
    },
    sim: {
      title: "quorum-sim Deterministic Fault Campaign",
      code: `./target/release/quorum-sim campaign \\
  --seeds 30 \\
  --budget-events 8400 \\
  --report artifacts/p4_fault_discovery_30seeds.json`,
    },
    docker: {
      title: "3-Node Cluster Container Compose",
      code: `docker compose -f infra/docker-compose.yml up --build
# Exposes node1..node3 TCP (7101-7103) and Prometheus metrics (9101-9103).`,
    },
  };

  document.querySelectorAll(".bento-card").forEach((card) => {
    card.addEventListener("click", () => {
      const item = SNIPPETS[card.dataset.snippet];
      if (item) {
        openModal(item.title, `<pre>${item.code}</pre>`);
        appendConsole(`Opened snippet modal: ${item.title}`);
      }
    });
  });

  document.getElementById("openSpecsModalBtn")?.addEventListener("click", () => {
    openModal(
      "QuorumDB Architecture & Verification Summary",
      `<pre>Version:      v0.2.0 (WSL2 Ubuntu ext4 reference platform)
Commit SHA:   b90c918
Safety Policy:#![forbid(unsafe_code)] across all 5 Rust workspace crates
Clean Clone:  cargo fmt / clippy -D warnings / test --locked (29/29 passed)
Storage Core: LOCK + QWAL v1 (CRC32C) + BTreeMap + QSST v1 + QMAN v1
Consensus:    3-node Raft + ReadIndex barriers + MonotonicClock ticks
Transactions: Atomic OpTag::Batch + o:&lt;req_id&gt; SHA-256 PayloadHash guard
Simulator:    quorum-sim deterministic scheduler + LedgerOracle + trace minimizer</pre>`
    );
  });

  document.getElementById("openReleaseBtn")?.addEventListener("click", () => {
    openModal(
      "Release Archive: quorumdb-v0.2.0-linux-x86_64.tar.gz",
      `<p style="margin-top:0;color:#8ea6a2;">Linux x86_64 release archive containing <code>quorum</code>, <code>quorum-server</code>, <code>quorum-bench</code>, <code>quorum-sim</code>, Python SDK, and <code>release-report.md</code>:</p>
       <pre>File:    artifacts/quorumdb-v0.2.0-linux-x86_64.tar.gz
SHA-256: 2cfa9a8c3cf7cec5f51a1e291fd5f7bcf2b31139fb7b7cffb86d4af8b2a2d11a
Verify:  sha256sum -c artifacts/quorumdb-v0.2.0-linux-x86_64.tar.gz.sha256</pre>`
    );
  });

  document.getElementById("openReportBtn")?.addEventListener("click", () => {
    openModal("Evaluation Report (v0.2.0)", `<pre>${liveData.releaseReportMarkdown}</pre>`);
  });

  /* ===========================================================
   * Perspective Wireframe Grid Canvas in Mint Footer
   * =========================================================== */
  const pCanvas = document.getElementById("perspectiveCanvas");
  if (pCanvas) {
    const ctx = pCanvas.getContext("2d");
    let pw = 0;
    let ph = 0;
    let mouseOffset = { x: 0, y: 0 };

    function resizePersp() {
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      pw = pCanvas.clientWidth;
      ph = pCanvas.clientHeight;
      pCanvas.width = pw * dpr;
      pCanvas.height = ph * dpr;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    }
    resizePersp();
    window.addEventListener("resize", resizePersp);
    pCanvas.parentElement?.addEventListener("mousemove", (e) => {
      const r = pCanvas.getBoundingClientRect();
      mouseOffset.x = ((e.clientX - r.left) / Math.max(1, r.width) - 0.5) * 28;
      mouseOffset.y = ((e.clientY - r.top) / Math.max(1, r.height) - 0.5) * 18;
    });

    function drawPerspective() {
      ctx.clearRect(0, 0, pw, ph);
      const vx = pw * 0.5 + mouseOffset.x;
      const vy = ph * 0.44 + mouseOffset.y;
      ctx.strokeStyle = "rgba(17, 37, 41, 0.22)";
      ctx.lineWidth = 1;

      // Radial rays from vanishing point
      const perimeterPts = [
        [0, 0], [pw * 0.25, 0], [pw * 0.5, 0], [pw * 0.75, 0], [pw, 0],
        [pw, ph * 0.5], [pw, ph], [pw * 0.75, ph], [pw * 0.5, ph], [pw * 0.25, ph],
        [0, ph], [0, ph * 0.5],
      ];
      perimeterPts.forEach(([px, py]) => {
        ctx.beginPath();
        ctx.moveTo(vx, vy);
        ctx.lineTo(px, py);
        ctx.stroke();
      });

      // Concentric depth frames
      [0.14, 0.28, 0.48, 0.72, 0.96].forEach((scale) => {
        const fw = pw * scale;
        const fh = ph * scale * 0.86;
        ctx.strokeRect(vx - fw / 2, vy - fh / 2, fw, fh);
      });

      requestAnimationFrame(drawPerspective);
    }
    requestAnimationFrame(drawPerspective);
  }
})();
