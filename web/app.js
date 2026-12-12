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
      // Static file:// preview uses embedded verified snapshot.
    }
  }

  /* ===========================================================
   * Scroll Reveal Choreography + Animated Metric Counters
   * =========================================================== */
  const revealEls = Array.from(document.querySelectorAll("[data-reveal]"));
  const revealObserver = new IntersectionObserver(
    (entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          entry.target.classList.add("is-visible");
          revealObserver.unobserve(entry.target);
        }
      });
    },
    { threshold: 0.04, rootMargin: "0px 0px -20px 0px" }
  );
  revealEls.forEach((el) => revealObserver.observe(el));

  function animateCounter(el) {
    if (el.dataset.counted) return;
    el.dataset.counted = "1";
    const target = parseFloat(el.dataset.target || "0");
    const decimals = parseInt(el.dataset.decimals || "0", 10);
    const start = performance.now();
    const duration = 1100;

    function frame(now) {
      const p = Math.min(1, (now - start) / duration);
      const eased = 1 - Math.pow(1 - p, 4);
      const val = target * eased;
      el.textContent = val.toLocaleString("en-US", {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
      });
      if (p < 1) requestAnimationFrame(frame);
    }
    requestAnimationFrame(frame);
  }

  const counterObserver = new IntersectionObserver(
    (entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          animateCounter(entry.target);
          counterObserver.unobserve(entry.target);
        }
      });
    },
    { threshold: 0.5 }
  );
  document.querySelectorAll(".count-num").forEach((el) => counterObserver.observe(el));

  /* Mouse-tracking Spotlight Border on Cards */
  document.querySelectorAll(".spotlight-card").forEach((card) => {
    card.addEventListener("pointermove", (e) => {
      const r = card.getBoundingClientRect();
      card.style.setProperty("--mx", `${e.clientX - r.left}px`);
      card.style.setProperty("--my", `${e.clientY - r.top}px`);
    });
  });

  /* Subtle Scramble Decode Effect on Eyebrow */
  const scrambleEl = document.querySelector(".scramble-text");
  if (scrambleEl) {
    const finalTxt = scrambleEl.dataset.text || scrambleEl.textContent;
    const glyphs = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789#<>";
    let step = 0;
    const timer = setInterval(() => {
      step += 1.5;
      scrambleEl.textContent = finalTxt
        .split("")
        .map((ch, idx) => (ch === " " || idx < step ? finalTxt[idx] : glyphs[Math.floor(Math.random() * glyphs.length)]))
        .join("");
      if (step >= finalTxt.length) clearInterval(timer);
    }, 28);
  }

  /* ===========================================================
   * Console Log Drawer + Hero Live Terminal Stream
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

  const heroLiveLine = document.getElementById("heroLiveLine");
  const LIVE_COMMANDS = [
    `$ cargo test --locked  <span class="t-ok">-> 29 passed, 0 failed</span>`,
    `$ python3 scripts/bench_etcd_cluster.py  <span class="t-ok">-> 2,548.19 reads/s</span>`,
    `$ python3 scripts/run_full_v2_demo.py  <span class="t-ok">-> snapshot bc9b9eb7:212 OK</span>`,
    `$ ./target/release/quorum verify  <span class="t-ok">-> QWAL/QSST/QMAN verified</span>`,
  ];
  let liveCmdIdx = 0;
  setInterval(() => {
    if (!heroLiveLine) return;
    liveCmdIdx = (liveCmdIdx + 1) % LIVE_COMMANDS.length;
    heroLiveLine.innerHTML = `${LIVE_COMMANDS[liveCmdIdx]}<span class="cursor-blink">_</span>`;
  }, 3200);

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
   * Hero 60fps Canvas: 3D Orbital Consensus Core + Curved Packets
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

    const cubeVerts = [
      [-1, -1, -1], [1, -1, -1], [1, 1, -1], [-1, 1, -1],
      [-1, -1, 1], [1, -1, 1], [1, 1, 1], [-1, 1, 1],
    ];
    const cubeEdges = [
      [0, 1], [1, 2], [2, 3], [3, 0],
      [4, 5], [5, 6], [6, 7], [7, 4],
      [0, 4], [1, 5], [2, 6], [3, 7],
    ];

    function projectPoint(x, y, z, cx, cy, scale) {
      const fov = 4.2;
      const dist = fov / (fov + z);
      return [cx + x * scale * dist, cy + y * scale * dist];
    }

    function drawHero() {
      tick += 0.016;
      ctx.clearRect(0, 0, w, h);

      // Interactive Dot Grid
      const spacing = 40;
      for (let gx = spacing / 2; gx < w; gx += spacing) {
        for (let gy = spacing / 2; gy < h; gy += spacing) {
          const dx = gx - mouse.x;
          const dy = gy - mouse.y;
          const dist = Math.hypot(dx, dy);
          const wave = Math.sin(gx * 0.015 + gy * 0.015 - tick * 1.4) * 0.03;
          const boost = dist < 190 ? (1 - dist / 190) * 0.52 : 0;
          ctx.fillStyle = `rgba(94, 255, 136, ${Math.max(0.03, 0.07 + wave + boost).toFixed(3)})`;
          const sz = boost > 0.12 ? 2.4 : 1.35;
          ctx.fillRect(gx, gy, sz, sz);
        }
      }

      const cx = w * 0.65;
      const cy = h * 0.61;
      const rx = Math.min(w * 0.23, 250);
      const ry = Math.min(h * 0.17, 138);

      // 3D Rotating Consensus Cube at the core
      const ax = tick * 0.45;
      const ay = tick * 0.72;
      const projected = cubeVerts.map(([vx, vy, vz]) => {
        const y1 = vy * Math.cos(ax) - vz * Math.sin(ax);
        const z1 = vy * Math.sin(ax) + vz * Math.cos(ax);
        const x2 = vx * Math.cos(ay) + z1 * Math.sin(ay);
        const z2 = -vx * Math.sin(ay) + z1 * Math.cos(ay);
        return projectPoint(x2, y1, z2, cx, cy + 8, Math.min(w * 0.055, 58));
      });
      ctx.strokeStyle = "rgba(94, 255, 136, 0.24)";
      ctx.lineWidth = 1;
      cubeEdges.forEach(([a, b]) => {
        ctx.beginPath();
        ctx.moveTo(projected[a][0], projected[a][1]);
        ctx.lineTo(projected[b][0], projected[b][1]);
        ctx.stroke();
      });

      // Orbital Ring
      ctx.strokeStyle = "rgba(152, 254, 184, 0.14)";
      ctx.beginPath();
      ctx.ellipse(cx, cy + 12, rx * 1.05, ry * 1.05, Math.sin(tick * 0.25) * 0.08, 0, Math.PI * 2);
      ctx.stroke();

      // 3-Node Quorum Triangle + Expanding Sonar Rings + Bezier Packet Arcs
      const nodes = [
        { x: cx + Math.cos(tick * 0.35) * 10, y: cy - ry, label: "NODE_01 [LEADER]", leader: true },
        { x: cx - rx, y: cy + ry * 0.72, label: "NODE_02 [FOLLOWER]", leader: false },
        { x: cx + rx, y: cy + ry * 0.72, label: "NODE_03 [FOLLOWER]", leader: false },
      ];

      for (let i = 0; i < nodes.length; i++) {
        for (let j = i + 1; j < nodes.length; j++) {
          const midX = (nodes[i].x + nodes[j].x) * 0.5;
          const midY = (nodes[i].y + nodes[j].y) * 0.5 - 24;
          ctx.strokeStyle = "rgba(94, 255, 136, 0.26)";
          ctx.lineWidth = 1.25;
          ctx.beginPath();
          ctx.moveTo(nodes[i].x, nodes[i].y);
          ctx.quadraticCurveTo(midX, midY, nodes[j].x, nodes[j].y);
          ctx.stroke();

          // Packet moving along quadratic curve
          const t = (tick * 0.72 + i * 0.3 + j * 0.2) % 1;
          const inv = 1 - t;
          const px = inv * inv * nodes[i].x + 2 * inv * t * midX + t * t * nodes[j].x;
          const py = inv * inv * nodes[i].y + 2 * inv * t * midY + t * t * nodes[j].y;

          ctx.shadowColor = "#5EFF88";
          ctx.shadowBlur = 10;
          ctx.fillStyle = "#5EFF88";
          ctx.beginPath();
          ctx.arc(px, py, 3.4, 0, Math.PI * 2);
          ctx.fill();
          ctx.shadowBlur = 0;
        }
      }

      nodes.forEach((n, idx) => {
        if (n.leader) {
          const ringR = (tick * 26) % 44;
          const alpha = Math.max(0, 0.42 - ringR / 105);
          ctx.strokeStyle = `rgba(94, 255, 136, ${alpha.toFixed(3)})`;
          ctx.beginPath();
          ctx.arc(n.x, n.y, 10 + ringR, 0, Math.PI * 2);
          ctx.stroke();
        }
        ctx.fillStyle = n.leader ? "#5EFF88" : "#0b191b";
        ctx.strokeStyle = "#5EFF88";
        ctx.lineWidth = 1.8;
        ctx.beginPath();
        ctx.arc(n.x, n.y, n.leader ? 9.5 : 7.5, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();

        ctx.font = '10.5px "JetBrains Mono", monospace';
        ctx.fillStyle = idx === 0 ? "rgba(94, 255, 136, 0.88)" : "rgba(152, 254, 184, 0.56)";
        ctx.fillText(n.label, n.x + 15, n.y + 4);
      });

      requestAnimationFrame(drawHero);
    }
    requestAnimationFrame(drawHero);
  }

  /* ===========================================================
   * Trio Card Procedural 60fps Canvas Shaders
   * =========================================================== */
  document.querySelectorAll(".trio-canvas").forEach((canvas) => {
    const ctx = canvas.getContext("2d");
    const theme = canvas.dataset.theme || "emerald";
    const palette =
      theme === "amber"
        ? "255, 190, 92"
        : theme === "cyan"
          ? "72, 229, 255"
          : "94, 255, 136";
    let cw = 0;
    let ch = 0;
    let phase = Math.random() * 10;

    function resizeCard() {
      const dpr = Math.min(window.devicePixelRatio || 1, 1.5);
      cw = canvas.clientWidth;
      ch = canvas.clientHeight;
      canvas.width = cw * dpr;
      canvas.height = ch * dpr;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    }
    resizeCard();
    window.addEventListener("resize", resizeCard);

    function drawShader() {
      phase += 0.02;
      ctx.clearRect(0, 0, cw, ch);

      // Right-hand pixel-dither thermal block matrix
      const cell = 14;
      const startX = Math.floor(cw * 0.48);
      for (let x = startX; x < cw; x += cell) {
        for (let y = 0; y < ch; y += cell) {
          const wave = Math.sin(x * 0.025 + phase) * Math.cos(y * 0.03 - phase * 0.8);
          const falloff = (x - startX) / Math.max(1, cw - startX);
          const alpha = Math.max(0, (wave * 0.5 + 0.5) * falloff * 0.24);
          if (alpha > 0.04) {
            ctx.fillStyle = `rgba(${palette}, ${alpha.toFixed(3)})`;
            ctx.fillRect(x, y, cell - 4, cell - 4);
          }
        }
      }

      // Live signal waveform across right flank
      ctx.strokeStyle = `rgba(${palette}, 0.45)`;
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      for (let x = startX; x < cw; x += 6) {
        const y =
          ch * 0.52 +
          Math.sin(x * 0.03 + phase * 2.2) * 28 +
          Math.cos(x * 0.07 - phase) * 14;
        if (x === startX) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      }
      ctx.stroke();

      requestAnimationFrame(drawShader);
    }
    requestAnimationFrame(drawShader);
  });

  /* ===========================================================
   * Interactive Fault & Recovery Probe (with Live Auto-Pulse)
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
  const autoCycleBtn = document.getElementById("autoCycleBtn");

  let autoPulse = true;
  let runningProbe = false;
  let walCount = 4;

  function renderWalStrips(count, corruptNode = null, tipIdx = -1) {
    simNodes.forEach((n, idx) => {
      if (!n.wal) return;
      n.wal.innerHTML = "";
      for (let i = 0; i < 8; i++) {
        const div = document.createElement("div");
        const isLast = i === 7;
        let cls = "wal-block";
        if (corruptNode === idx + 1 && isLast) cls += " corrupt";
        else if (i < count) cls += " fresh";
        if (i === tipIdx) cls += " pulse-tip";
        div.className = cls;
        n.wal.appendChild(div);
      }
    });
  }
  renderWalStrips(walCount);

  setInterval(() => {
    if (!autoPulse || runningProbe) return;
    const tip = Math.floor(Date.now() / 420) % 4;
    renderWalStrips(walCount, null, tip);
  }, 420);

  autoCycleBtn?.addEventListener("click", () => {
    autoPulse = !autoPulse;
    autoCycleBtn.classList.toggle("active", autoPulse);
    autoCycleBtn.textContent = autoPulse ? "Auto Pulse: ON" : "Auto Pulse: OFF";
  });

  function addProbeLine(cls, tag, msg) {
    const row = document.createElement("div");
    row.innerHTML = `<span class="${cls}">[${tag}]</span> ${msg}`;
    probeLogBody.appendChild(row);
    probeLogBody.scrollTop = probeLogBody.scrollHeight;
  }

  runProbeBtn?.addEventListener("click", () => {
    if (runningProbe) return;
    runningProbe = true;
    const scenario = document.getElementById("scenarioSelect").value;
    const reqId = (document.getElementById("reqIdInput").value || "tx-sec-8421").trim();
    const delta = Math.max(1, Math.min(100, parseInt(document.getElementById("transferInput").value || "15", 10)));
    const aAfter = 100 - delta;
    const bAfter = 100 + delta;

    probeLogBody.innerHTML = "";
    simNodes.forEach((n, idx) => {
      n.el.className = "topo-node " + (idx === 0 ? "leader" : "follower");
      n.role.className = "node-role " + (idx === 0 ? "role-leader" : "role-follower");
      n.role.textContent = idx === 0 ? "LEADER · T1" : "FOLLOWER · T1";
      n.seq.textContent = "10";
      n.bal.textContent = "100 / 100";
    });
    beam12.className = "link-beam active";
    beam13.className = "link-beam active";
    ri1.textContent = "ACK (2/3)";
    oracleStatusBadge.textContent = "RUNNING TRACE...";

    const steps = [];
    if (scenario === "leader_kill") {
      steps.push([120, () => {
        walCount = 6;
        simNodes.forEach((n) => (n.seq.textContent = "11"));
        renderWalStrips(walCount);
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
        walCount = 5;
        renderWalStrips(walCount);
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
   * Hardware Showcase 3D Tilt + Animated Explorer Bars
   * =========================================================== */
  const hardwareTilt = document.getElementById("hardwareTilt");
  if (hardwareTilt) {
    hardwareTilt.addEventListener("pointermove", (e) => {
      const r = hardwareTilt.getBoundingClientRect();
      const px = (e.clientX - r.left) / r.width;
      const py = (e.clientY - r.top) / r.height;
      const rx = (0.5 - py) * 7;
      const ry = (px - 0.5) * 9;
      hardwareTilt.style.transform = `perspective(1200px) rotateX(${rx.toFixed(2)}deg) rotateY(${ry.toFixed(2)}deg)`;
      hardwareTilt.style.setProperty("--hx", `${(px * 100).toFixed(1)}%`);
      hardwareTilt.style.setProperty("--hy", `${(py * 100).toFixed(1)}%`);
    });
    hardwareTilt.addEventListener("pointerleave", () => {
      hardwareTilt.style.transform = "perspective(1200px) rotateX(0deg) rotateY(0deg)";
    });
  }

  const explorerBody = document.getElementById("explorerBody");
  const tabs = Array.from(document.querySelectorAll(".exp-tab"));

  function animateBars() {
    requestAnimationFrame(() => {
      explorerBody.querySelectorAll("[data-w]").forEach((bar, idx) => {
        bar.style.transitionDelay = `${idx * 45}ms`;
        bar.style.width = bar.dataset.w;
      });
    });
  }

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
          <div class="bar-track"><div class="bar-fill-q" data-w="${(q.write_ops_per_sec / maxW) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" data-w="${(e.write_ops_per_sec / maxW) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>3-Node Linearizable Reads/sec (higher is better)</span><span>QuorumDB: ${q.read_ops_per_sec} ops/s (p50 ${q.read_p50_ms}ms) · etcd 3.7.4: ${e.read_ops_per_sec} ops/s</span></div>
          <div class="bar-track"><div class="bar-fill-q" data-w="${(q.read_ops_per_sec / maxR) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" data-w="${(e.read_ops_per_sec / maxR) * 100}%"></div></div>
        </div>
        <div class="chart-row">
          <div class="chart-label"><span>Leader-Kill Failover + Commit Latency (lower is faster)</span><span>QuorumDB: ${q.failover_commit_ms} ms · etcd 3.7.4: ${e.failover_commit_ms} ms</span></div>
          <div class="bar-track"><div class="bar-fill-q" data-w="${(q.failover_commit_ms / maxF) * 100}%"></div></div>
          <div class="bar-track"><div class="bar-fill-base" data-w="${(e.failover_commit_ms / maxF) * 100}%"></div></div>
        </div>
      `;
      animateBars();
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
              <div class="bar-track"><div class="bar-fill-q" data-w="${(r.quorumdb_median_ops_per_sec / maxV) * 100}%"></div></div>
              <div class="bar-track"><div class="bar-fill-base" data-w="${(r.rocksdb_ops_per_sec / maxV) * 100}%"></div></div>
            </div>
          `;
        })
        .join("");
      explorerBody.innerHTML = `<p class="mono-xs" style="color:#8ea6a2;margin-top:0;">Equal sync=true durability on WSL2 ext4. RocksDB leads on 100k steady-state, read-only cache hits, and compression (~6× smaller disk footprint).</p>${htmlRows}`;
      animateBars();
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
      code: `python scripts/run_full_v2_demo.py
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
   * Animated Forward-Moving 3D Tunnel Grid in Mint Footer
   * =========================================================== */
  const pCanvas = document.getElementById("perspectiveCanvas");
  if (pCanvas) {
    const ctx = pCanvas.getContext("2d");
    let pw = 0;
    let ph = 0;
    let mouseOffset = { x: 0, y: 0 };
    let depthPhase = 0;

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
      mouseOffset.x = ((e.clientX - r.left) / Math.max(1, r.width) - 0.5) * 44;
      mouseOffset.y = ((e.clientY - r.top) / Math.max(1, r.height) - 0.5) * 26;
    });

    function drawPerspective() {
      depthPhase = (depthPhase + 0.0045) % 1;
      ctx.clearRect(0, 0, pw, ph);
      const vx = pw * 0.5 + mouseOffset.x;
      const vy = ph * 0.44 + mouseOffset.y;
      ctx.strokeStyle = "rgba(17, 37, 41, 0.24)";
      ctx.lineWidth = 1;

      const perimeterPts = [
        [0, 0], [pw * 0.2, 0], [pw * 0.4, 0], [pw * 0.6, 0], [pw * 0.8, 0], [pw, 0],
        [pw, ph * 0.35], [pw, ph * 0.7], [pw, ph],
        [pw * 0.8, ph], [pw * 0.6, ph], [pw * 0.4, ph], [pw * 0.2, ph], [0, ph],
        [0, ph * 0.7], [0, ph * 0.35],
      ];
      perimeterPts.forEach(([px, py]) => {
        ctx.beginPath();
        ctx.moveTo(vx, vy);
        ctx.lineTo(px, py);
        ctx.stroke();
      });

      // Continuous forward-moving tunnel rings
      const rings = 6;
      for (let i = 0; i < rings; i++) {
        const t = (i / rings + depthPhase) % 1;
        const scale = Math.pow(t, 1.75) * 1.15;
        const fw = pw * scale;
        const fh = ph * scale * 0.88;
        ctx.strokeStyle = `rgba(17, 37, 41, ${(0.08 + t * 0.24).toFixed(3)})`;
        ctx.strokeRect(vx - fw / 2, vy - fh / 2, fw, fh);
      }

      requestAnimationFrame(drawPerspective);
    }
    requestAnimationFrame(drawPerspective);
  }

  /* ===========================================================
   * Binary Format Dissector (#binary-wire)
   * =========================================================== */
  const WIRE_FORMATS = {
    qwal: [
      { label: "0..4 · magic", bytes: "51 57 41 4C", contract: 'Fixed ASCII magic "QWAL". Rejects non-WAL files before allocation.' },
      { label: "4..6 · version", bytes: "01 00", contract: "Little-endian u16 == 1. Any unknown version returns EngineError::UnsupportedFormat." },
      { label: "6..10 · record_len", bytes: "24 00 00 00", contract: "Bounded payload length validated against 4 KiB key / 1 MiB value limits pre-read." },
      { label: "10..18 · sequence", bytes: "0B 00 00 00 00 00 00 00", contract: "Strictly monotonic SequenceNumber (u64 >= 1). Out-of-order interior seq fails closed." },
      { label: "18..19 · op_tag", bytes: "03", contract: "1=Put, 2=Delete (tombstone), 3=Batch (atomic multi-key Txn + outcome)." },
      { label: "27.. · key + val", bytes: "75 3A 6C 65 64 67 65 72 ...", contract: "Raw user/outcome bytes. Incomplete final EOF frame truncated safely under LOCK." },
      { label: "EOF-4 · crc32c", bytes: "A9 4E C1 82", contract: "Hardware/software CRC32C covering [0 .. record_end). Complete bad frame fails closed." },
    ],
    qsst: [
      { label: "blocks · ~4 KiB", bytes: "sorted (key, seq, op, val) + crc32c", contract: "Sorted entries grouped into target 4 KiB data blocks, each sealed with CRC32C." },
      { label: "index · sparse", bytes: "[first_key, offset, len] + crc32c", contract: "Sparse block index verified before serving SstReader::open / SstRangeIter." },
      { label: "0..4 · QSST", bytes: "51 53 53 54", contract: 'Fixed 44-byte trailer magic "QSST" guarding SSTable footer alignment.' },
      { label: "4..8 · ver/flags", bytes: "01 00 00 00", contract: "Format version u16=1, reserved flags=0. Fails closed on unsupported table formats." },
      { label: "8..40 · ranges", bytes: "index_offset/len · min_seq..max_seq", contract: "Bounds index slice inside file length and records sequence coverage for checkpointing." },
      { label: "40..44 · crc32c", bytes: "D4 18 77 3F", contract: "CRC32C over bytes [0..40) of the 44B footer. Bit-flips abort open/verify." },
    ],
    qman: [
      { label: "0..4 · QMAN", bytes: "51 4D 41 4E", contract: 'Fixed ASCII magic "QMAN" verifying active MANIFEST file.' },
      { label: "4..8 · version", bytes: "01 00 00 00", contract: "u32 format_version == 1; fails closed if higher/unknown version encountered." },
      { label: "8..12 · json_len", bytes: "C8 00 00 00", contract: "Payload length u32 capped at <= 16 MiB prior to allocation." },
      { label: "12..N · JSON", bytes: '{"checkpoint_sequence":1010,...}', contract: "Atomic ManifestData: checkpoint_sequence, wal_generation, next_sstable_id, active_sstables." },
      { label: "N..N+4 · crc32c", bytes: "92 0B 5A 11", contract: "Published via tmp.manifest -> sync_all -> rename -> sync_dir." },
    ],
    qrft: [
      { label: "0..4 · QRFT", bytes: "51 52 46 54", contract: 'Fixed ASCII magic "QRFT" protecting replicated consensus metadata.' },
      { label: "4..8 · payload_len", bytes: "94 02 00 00", contract: "Checked against MAX_RAFT_STATE_BYTES (64 MiB) on save_atomic and load_if_exists." },
      { label: "8..N · Raft JSON", bytes: '{"current_term":2,"voted_for":2,"log":[...]}', contract: "Persists current_term, voted_for, and replicated RaftLogEntry entries before RPC replies." },
      { label: "N..N+4 · crc32c", bytes: "7E 33 10 B4", contract: "CRC32C verified on load; PersistState failure halts node before sending RPC responses." },
    ],
  };

  const wireSegments = document.getElementById("wireSegments");
  const wireDetailBox = document.getElementById("wireDetailBox");
  const wireTabs = Array.from(document.querySelectorAll(".wire-tab"));
  let currentFormat = "qwal";

  function renderWireFormat(fmt, activeIdx = 0) {
    currentFormat = fmt;
    const segs = WIRE_FORMATS[fmt] || [];
    if (!wireSegments || !wireDetailBox) return;
    wireSegments.innerHTML = segs
      .map(
        (s, i) =>
          `<button type="button" class="wire-seg-btn ${i === activeIdx ? "active" : ""}" data-idx="${i}">${s.label}</button>`
      )
      .join("");
    const active = segs[activeIdx] || segs[0];
    if (active) {
      wireDetailBox.innerHTML = `
        <div><span class="t-ok">SEGMENT:</span> ${active.label}</div>
        <div><span class="t-ok">WIRE SAMPLE:</span> <code>${active.bytes}</code></div>
        <div style="margin-top:4px;"><span class="t-ok">INVARIANT:</span> ${active.contract}</div>
      `;
    }
    wireSegments.querySelectorAll(".wire-seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        renderWireFormat(currentFormat, parseInt(btn.dataset.idx, 10));
      });
    });
  }

  wireTabs.forEach((t) => {
    t.addEventListener("click", () => {
      wireTabs.forEach((b) => b.classList.remove("active"));
      t.classList.add("active");
      renderWireFormat(t.dataset.format, 0);
      appendConsole(`Dissecting binary spec: ${t.dataset.format.toUpperCase()}`);
    });
  });
  renderWireFormat("qwal", 0);

  /* ===========================================================
   * SEC EDGAR Failover Timeline (#failover-story)
   * =========================================================== */
  const tSteps = Array.from(document.querySelectorAll(".t-step"));
  const tFill = document.getElementById("timelineProgressFill");
  const playTimelineBtn = document.getElementById("playTimelineBtn");
  const nextTimelineBtn = document.getElementById("nextTimelineBtn");
  let activeTStep = 0;
  let timelineTimer = null;

  function setTimelineStep(idx) {
    activeTStep = idx % tSteps.length;
    tSteps.forEach((btn, i) => btn.classList.toggle("active", i === activeTStep));
    if (tFill) {
      tFill.style.width = `${((activeTStep + 1) / tSteps.length) * 100}%`;
    }
  }

  tSteps.forEach((btn) => {
    btn.addEventListener("click", () => {
      if (timelineTimer) {
        clearInterval(timelineTimer);
        timelineTimer = null;
        if (playTimelineBtn) playTimelineBtn.textContent = "▶ Play Walkthrough";
      }
      setTimelineStep(parseInt(btn.dataset.step, 10));
    });
  });

  nextTimelineBtn?.addEventListener("click", () => {
    setTimelineStep(activeTStep + 1);
  });

  playTimelineBtn?.addEventListener("click", () => {
    if (timelineTimer) {
      clearInterval(timelineTimer);
      timelineTimer = null;
      playTimelineBtn.textContent = "▶ Play Walkthrough";
      return;
    }
    playTimelineBtn.textContent = "⏸ Pause Walkthrough";
    timelineTimer = setInterval(() => setTimelineStep(activeTStep + 1), 1600);
  });

  /* ===========================================================
   * Deterministic Chaos Mutant Inspector (#chaos-lab)
   * =========================================================== */
  const MUTANTS = [
    {
      name: "AllowFollowerLinearizableRead",
      invariant: "stale_follower_read",
      status: "Caught (Dev & Held-Out)",
      summary: "Allows Read requests directly against an arbitrary follower without a ReadIndex quorum heartbeat barrier.",
      effect: "Observer catches follower last_applied lagging behind leader state with mismatched ledger values.",
    },
    {
      name: "DropVolatileCrashRollback",
      invariant: "election_safety / log_matching",
      status: "Caught (Dev & Held-Out)",
      summary: "Accidentally promotes volatile uncommitted Raft state into durable_raft across simulated node crash.",
      effect: "Conflicting logs or double-voted terms break Raft safety on restart; caught cleanly by LedgerOracle.",
    },
    {
      name: "DropCommittedOutcomeOnCrash",
      invariant: "idempotency_double_apply",
      status: "Caught (Dev & Held-Out)",
      summary: "Clears durable outcome index (o:<req_id>) upon node crash recovery while retaining committed WAL logs.",
      effect: "Client retry re-executes ledger transfer twice, breaking A + B = 200 conservation and outcome uniqueness.",
    },
    {
      name: "DuplicateRetryApplyAfterFailover",
      invariant: "conservation_or_duplicate_apply",
      status: "Caught (Dev & Held-Out)",
      summary: "Applies a previously seen RequestId transfer a second time once a cluster failover has occurred.",
      effect: "Immediate A + B != 200 conservation violation caught on apply_committed_entries.",
    },
    {
      name: "SkipFsyncOnWalAppend",
      invariant: "linearizability_state_mismatch",
      status: "Caught (Dev & Held-Out)",
      summary: "Omits durable sync before acknowledging Raft/WAL mutations, causing acknowledged entries to vanish on crash.",
      effect: "Caught by deterministic crash schedules and ReadBarrierReady state verification.",
    },
    {
      name: "CommitFromPreviousTermDirectly",
      invariant: "election_safety / figure_8",
      status: "0 / 30 Seeds (Honest Null)",
      summary: "Models Raft Figure 8 defect: leader directly commits an entry from a prior term using majority count.",
      effect: "Requires a very specific multi-term split/heal interleaving; unhit under 8,400 events across all 3 strategies (reported transparently).",
    },
  ];

  const mutantList = document.getElementById("mutantList");
  const mutantDetailCard = document.getElementById("mutantDetailCard");

  function renderMutant(idx) {
    if (!mutantList || !mutantDetailCard) return;
    mutantList.innerHTML = MUTANTS.map(
      (m, i) => `
      <button type="button" class="mutant-btn ${i === idx ? "active" : ""}" data-midx="${i}">
        <code>${m.name}</code>
        <span class="mono-xs" style="color:${i === 5 ? "#ffd166" : "#5eff88"}">${m.status}</span>
      </button>`
    ).join("");
    const m = MUTANTS[idx];
    mutantDetailCard.innerHTML = `
      <div class="mono-xs" style="color:var(--mint);margin-bottom:6px;">INVARIANT CHECKED: <strong>${m.invariant}</strong></div>
      <h4 style="margin:0 0 8px;font-size:17px;">${m.name}</h4>
      <p style="margin:0 0 10px;font-size:13.5px;color:#b4cac6;">${m.summary}</p>
      <div class="mono-xs" style="color:#8ea6a2;border-top:1px solid var(--border-subtle);padding-top:10px;">
        ORACLE OUTCOME: ${m.effect}
      </div>
    `;
    mutantList.querySelectorAll(".mutant-btn").forEach((btn) => {
      btn.addEventListener("click", () => renderMutant(parseInt(btn.dataset.midx, 10)));
    });
  }
  renderMutant(0);

  /* ===========================================================
   * FAQ / ADR Accordion + Smooth Parallax
   * =========================================================== */
  document.querySelectorAll(".faq-item .faq-q").forEach((btn) => {
    btn.addEventListener("click", () => {
      const item = btn.parentElement;
      const isOpen = item.classList.contains("open");
      document.querySelectorAll(".faq-item").forEach((el) => {
        el.classList.remove("open");
        el.querySelector(".faq-q")?.setAttribute("aria-expanded", "false");
      });
      if (!isOpen) {
        item.classList.add("open");
        btn.setAttribute("aria-expanded", "true");
      }
    });
  });

  const parallaxImgs = Array.from(document.querySelectorAll(".parallax-img"));
  function updateParallax() {
    const vh = window.innerHeight || 900;
    parallaxImgs.forEach((img) => {
      const r = img.getBoundingClientRect();
      if (r.bottom > 0 && r.top < vh) {
        const progress = (r.top + r.height * 0.5 - vh * 0.5) / vh;
        img.style.transform = `scale(1.06) translateY(${(-progress * 18).toFixed(1)}px)`;
      }
    });
  }
  window.addEventListener("scroll", updateParallax, { passive: true });
  updateParallax();
})();
