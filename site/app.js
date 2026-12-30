// Live GitHub star count: fetched cleanly, left as "–" if offline or rate-limited.
(async function repoStats() {
  try {
    const res = await fetch("https://api.github.com/repos/conduktor/http-over-kafka");
    if (!res.ok) return;
    const repo = await res.json();
    const fmt = (n) => (n >= 1000 ? (n / 1000).toFixed(1).replace(/\.0$/, "") + "k" : String(n));
    const set = (key, value) =>
      document.querySelectorAll(`[data-gh="${key}"]`).forEach((el) => (el.textContent = fmt(value)));
    set("stars", repo.stargazers_count);
    set("forks", repo.forks_count);
    set("issues", repo.open_issues_count);
  } catch (_) {
    /* offline or rate-limited: keep placeholder */
  }
})();

const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

// Mobile navigation drawer + active section highlight.
(function navigation() {
  const toggle = document.querySelector(".nav-toggle");
  const linksWrap = document.getElementById("nav-links");
  if (!linksWrap) return;

  const closeMenu = () => {
    if (!toggle) return;
    linksWrap.classList.remove("is-open");
    toggle.setAttribute("aria-expanded", "false");
  };

  if (toggle) {
    toggle.addEventListener("click", () => {
      const open = linksWrap.classList.toggle("is-open");
      toggle.setAttribute("aria-expanded", String(open));
    });
    linksWrap.querySelectorAll("a").forEach((a) => a.addEventListener("click", closeMenu));
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") closeMenu();
    });
    document.addEventListener("click", (e) => {
      if (!e.target.closest(".nav")) closeMenu();
    });
  }

  // Highlight current section anchor while scrolling.
  if (!("IntersectionObserver" in window)) return;
  const anchors = [...linksWrap.querySelectorAll('a[href^="#"]')];
  const byId = new Map(anchors.map((a) => [a.getAttribute("href").slice(1), a]));
  const io = new IntersectionObserver(
    (entries) => {
      entries.forEach((entry) => {
        if (!entry.isIntersecting) return;
        const active = byId.get(entry.target.id);
        if (!active) return;
        anchors.forEach((a) => a.classList.toggle("is-active", a === active));
      });
    },
    { rootMargin: "-28% 0px -60% 0px", threshold: 0 }
  );
  byId.forEach((_, id) => {
    const sec = document.getElementById(id);
    if (sec) io.observe(sec);
  });
})();

// Scroll reveal: gentle staggered entrance per visible block.
(function reveal() {
  const items = document.querySelectorAll(".reveal");
  if (reducedMotion || !("IntersectionObserver" in window)) {
    items.forEach((el) => el.classList.add("in"));
    return;
  }
  const io = new IntersectionObserver(
    (entries) => {
      entries.forEach((e) => {
        if (e.isIntersecting) {
          e.target.classList.add("in");
          io.unobserve(e.target);
        }
      });
    },
    { rootMargin: "0px 0px -6% 0px", threshold: 0.06 }
  );
  items.forEach((el, i) => {
    el.style.transitionDelay = `${(i % 4) * 65}ms`;
    io.observe(el);
  });
})();

// Ticker: duplicate children once for seamless infinite loop.
(function ticker() {
  const track = document.querySelector("[data-ticker]");
  if (!track || reducedMotion) return;
  [...track.children].forEach((c) => {
    const d = c.cloneNode(true);
    d.setAttribute("aria-hidden", "true");
    track.appendChild(d);
  });
})();

// Copy buttons on terminal and OpenAPI YAML blocks.
document.querySelectorAll(".copy").forEach((btn) => {
  btn.addEventListener("click", async () => {
    const scope = btn.closest(".term-cmd, .code-card") || btn.parentElement;
    const codeEl = scope ? scope.querySelector("code") : null;
    if (!codeEl) return;
    try {
      await navigator.clipboard.writeText(codeEl.innerText);
      btn.textContent = "Copied";
    } catch (_) {
      btn.textContent = "Select & copy";
    }
    setTimeout(() => (btn.textContent = "Copy"), 1600);
  });
});

// Interactive Accessible Tab Switchers (3-Mode Adoption & 4-Crash-Point Proof Explorer).
(function tabSwitchers() {
  const scopes = [...document.querySelectorAll("[data-tab-scope], .modes-wrap")];
  const uniqueScopes = [...new Set(scopes)];
  uniqueScopes.forEach((scope) => {
    const tabs = [...scope.querySelectorAll("[data-mode-tab]")];
    const panels = [...scope.querySelectorAll("[data-mode-panel]")];
    if (!tabs.length || !panels.length) return;

    function activate(mode, moveFocus) {
      tabs.forEach((tab) => {
        const selected = tab.dataset.modeTab === mode;
        tab.classList.toggle("is-active", selected);
        tab.setAttribute("aria-selected", String(selected));
        tab.tabIndex = selected ? 0 : -1;
        if (selected && moveFocus) tab.focus();
      });
      panels.forEach((panel) => {
        const match = panel.dataset.modePanel === mode;
        panel.hidden = !match;
      });
    }

    tabs.forEach((tab, idx) => {
      tab.addEventListener("click", () => activate(tab.dataset.modeTab, false));
      tab.addEventListener("keydown", (e) => {
        let nextIdx = null;
        if (e.key === "ArrowRight" || e.key === "ArrowDown") nextIdx = (idx + 1) % tabs.length;
        else if (e.key === "ArrowLeft" || e.key === "ArrowUp") nextIdx = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === "Home") nextIdx = 0;
        else if (e.key === "End") nextIdx = tabs.length - 1;
        if (nextIdx !== null) {
          e.preventDefault();
          activate(tabs[nextIdx].dataset.modeTab, true);
        }
      });
    });
  });
})();

// Hero stage: HTTP services on left -> Kafka backbone in middle -> Real-time consumers on right.
(function stage() {
  const canvas = document.querySelector("[data-stage]");
  if (!canvas) return;
  const ctx = canvas.getContext("2d");
  const services = ["checkout", "orders", "payments", "inventory", "shipping"];
  const consumers = ["AI agents", "fraud detection", "analytics", "partner feeds", "signed audit"];
  const events = [
    "OrderCreated",
    "PaymentCaptured",
    "StockReserved",
    "AddressChanged",
    "RefundIssued",
    "ShipmentSent",
    "CartCheckedOut",
  ];
  const C = {
    ink: "#0f172a",
    mute: "#64748b",
    hair: "rgba(15,23,42,0.10)",
    req: "#4f46e5",
    log: "#f97316",
    logFill: "#fff3e8",
    ev: "#10b981",
    fail: "#d97706",
  };

  let W = 0,
    H = 0,
    dpr = 1,
    geo = null;
  const calls = [],
    segs = [],
    outs = [],
    queue = [];
  let offset = 4811;

  function layout() {
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    W = canvas.clientWidth;
    H = canvas.clientHeight;
    canvas.width = W * dpr;
    canvas.height = H * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const compact = W < 660;
    const n = services.length;
    const top = 58,
      bottom = H - 38,
      step = (bottom - top) / (n - 1);
    geo = {
      compact,
      nodeW: compact ? 88 : 138,
      nodeH: compact ? 26 : 34,
      left: compact ? 12 : 38,
      right: W - (compact ? 12 : 38),
      ys: services.map((_, i) => top + i * step),
      band: {
        x0: W * (compact ? 0.34 : 0.3),
        x1: W * (compact ? 0.66 : 0.7),
        y: H / 2 + 8,
        h: compact ? 46 : 62,
      },
    };
  }

  const ease = (t) => 1 - Math.pow(1 - t, 3);
  function bez(p0, p1, t) {
    const mx = (p0.x + p1.x) / 2;
    const u = 1 - t;
    return {
      x: u * u * u * p0.x + 3 * u * u * t * mx + 3 * u * t * t * mx + t * t * t * p1.x,
      y: u * u * u * p0.y + 3 * u * u * t * p0.y + 3 * u * t * t * p1.y + t * t * t * p1.y,
    };
  }
  const svcPort = (i) => ({ x: geo.left + geo.nodeW, y: geo.ys[i] });
  const conPort = (i) => ({ x: geo.right - geo.nodeW, y: geo.ys[i] });
  const bandIn = () => ({ x: geo.band.x0, y: geo.band.y });
  const bandOut = () => ({ x: geo.band.x1, y: geo.band.y });

  function spawnCall() {
    const src = Math.floor(Math.random() * services.length);
    let dst = Math.floor(Math.random() * services.length);
    if (dst === src) dst = (dst + 2) % services.length;
    calls.push({
      src,
      dst,
      t: 0,
      phase: 0,
      ev: events[Math.floor(Math.random() * events.length)],
      fail: Math.random() < 0.14,
    });
  }

  function roundRect(x, y, w, h, r) {
    ctx.beginPath();
    ctx.roundRect(x, y, w, h, r);
  }
  function node(x, y, label, strokeColor, dotColor, align) {
    const { nodeW: w, nodeH: h, compact } = geo;
    const x0 = align === "left" ? x : x - w;
    roundRect(x0, y - h / 2, w, h, h / 2);
    ctx.fillStyle = "#ffffff";
    ctx.fill();
    ctx.strokeStyle = strokeColor;
    ctx.lineWidth = 1.5;
    ctx.stroke();

    if (!compact) {
      ctx.beginPath();
      ctx.arc(x0 + 14, y, 3.5, 0, Math.PI * 2);
      ctx.fillStyle = dotColor;
      ctx.fill();
    }

    ctx.fillStyle = C.ink;
    ctx.font = `500 ${compact ? 10.5 : 12.5}px Geist, system-ui, sans-serif`;
    ctx.textAlign = compact ? "center" : "left";
    ctx.textBaseline = "middle";
    ctx.fillText(label, compact ? x0 + w / 2 : x0 + 24, y + 0.5);
  }

  let last = 0,
    spawnAcc = 0,
    running = true;
  function frame(now) {
    if (!running) {
      last = now;
      requestAnimationFrame(frame);
      return;
    }
    const dt = Math.min(0.05, (now - (last || now)) / 1000);
    last = now;
    spawnAcc += dt;
    if (spawnAcc > (geo.compact ? 0.8 : 0.48) && queue.length < 4) {
      spawnAcc = 0;
      spawnCall();
    }
    draw(dt);
    requestAnimationFrame(frame);
  }

  function draw(dt) {
    ctx.clearRect(0, 0, W, H);
    const { band, compact } = geo;

    // Subtle architectural dot grid
    ctx.fillStyle = "rgba(15,23,42,0.055)";
    for (let x = 16; x < W; x += 24) {
      for (let y = 16; y < H; y += 24) {
        ctx.fillRect(x, y, 1.35, 1.35);
      }
    }

    // Column captions
    ctx.font = `600 ${compact ? 10.5 : 12}px Geist, system-ui, sans-serif`;
    ctx.fillStyle = C.mute;
    ctx.textBaseline = "alphabetic";
    ctx.textAlign = "left";
    ctx.fillText(compact ? "HTTP services" : "HTTP services (0 code changes)", geo.left, 30);
    ctx.textAlign = "right";
    ctx.fillText(compact ? "Live consumers" : "Real-time consumers & AI", geo.right, 30);
    ctx.textAlign = "center";
    ctx.fillStyle = "#c2410c";
    ctx.fillText(
      compact ? "Kafka backbone" : "Kafka backbone · signed CloudEvents",
      (band.x0 + band.x1) / 2,
      band.y - band.h / 2 - 14
    );

    // Wiring curves
    ctx.lineWidth = 1;
    ctx.strokeStyle = C.hair;
    services.forEach((_, i) => {
      const a = svcPort(i),
        b = bandIn();
      ctx.beginPath();
      for (let t = 0; t <= 1.001; t += 0.05) {
        const p = bez(a, b, t);
        t === 0 ? ctx.moveTo(p.x, p.y) : ctx.lineTo(p.x, p.y);
      }
      ctx.stroke();
    });
    consumers.forEach((_, i) => {
      const a = bandOut(),
        b = conPort(i);
      ctx.beginPath();
      for (let t = 0; t <= 1.001; t += 0.05) {
        const p = bez(a, b, t);
        t === 0 ? ctx.moveTo(p.x, p.y) : ctx.lineTo(p.x, p.y);
      }
      ctx.stroke();
    });

    // Kafka log backbone
    roundRect(band.x0, band.y - band.h / 2, band.x1 - band.x0, band.h, 15);
    ctx.fillStyle = C.logFill;
    ctx.fill();
    ctx.strokeStyle = "#fdba74";
    ctx.lineWidth = 1.6;
    ctx.stroke();

    // Ordered partition segments moving across the backbone
    const speed = (band.x1 - band.x0) / 4.8;
    const segW = compact ? 42 : 98,
      gap = 8;
    const lastSeg = segs[segs.length - 1];
    if (queue.length && (!lastSeg || lastSeg.x >= gap)) {
      const q = queue.shift();
      segs.push({ x: -segW, ev: q.ev, fail: q.fail, off: ++offset });
    }
    ctx.save();
    roundRect(band.x0, band.y - band.h / 2, band.x1 - band.x0, band.h, 15);
    ctx.clip();
    for (let i = segs.length - 1; i >= 0; i--) {
      const s = segs[i];
      s.x += speed * dt;
      const w = segW,
        h = band.h - 18;
      const x = band.x0 + s.x;
      roundRect(x, band.y - h / 2, w, h, 6);
      ctx.fillStyle = s.fail ? "#fef3c7" : "#ffffff";
      ctx.fill();
      ctx.fillStyle = s.fail ? C.fail : C.log;
      ctx.fillRect(x, band.y - h / 2, 3.2, h);
      if (!compact) {
        ctx.fillStyle = C.ink;
        ctx.font = "500 10.5px Geist Mono, monospace";
        ctx.textAlign = "left";
        ctx.textBaseline = "middle";
        ctx.fillText(s.fail ? "Failed (4xx)" : s.ev, x + 9, band.y - 7);
        ctx.fillStyle = C.mute;
        ctx.fillText(`off ${s.off}`, x + 9, band.y + 9);
      }
      if (x > band.x1 - w && !s.emitted) {
        s.emitted = true;
        if (s.fail) {
          // Failed attempts feed fraud detection (1) or signed audit (4) — never bogus business events!
          const auditTargets = [1, 4];
          outs.push({ dst: auditTargets[Math.floor(Math.random() * auditTargets.length)], t: 0, fail: true });
        } else {
          // Valid CloudEvents fan out to AI agents, analytics, partner feeds, fraud & audit.
          const first = Math.floor(Math.random() * consumers.length);
          const second = (first + 2) % consumers.length;
          outs.push({ dst: first, t: 0, fail: false });
          if (!compact) outs.push({ dst: second, t: -0.12, fail: false });
        }
      }
      if (x > band.x1 + 4) segs.splice(i, 1);
    }
    ctx.restore();

    // HTTP calls: caller -> Kafka backbone -> target HTTP service
    for (let i = calls.length - 1; i >= 0; i--) {
      const c = calls[i];
      c.t += dt * 1.15;
      let p;
      if (c.phase === 0) {
        p = bez(svcPort(c.src), bandIn(), ease(Math.min(c.t, 1)));
        if (c.t >= 1) {
          c.phase = 1;
          c.t = 0;
          queue.push({ ev: c.ev, fail: c.fail });
        }
      } else {
        p = bez(bandIn(), svcPort(c.dst), ease(Math.min(c.t, 1)));
        if (c.t >= 1) {
          calls.splice(i, 1);
          continue;
        }
      }
      ctx.beginPath();
      ctx.arc(p.x, p.y, c.phase === 0 ? 4.5 : 3.5, 0, Math.PI * 2);
      ctx.fillStyle = c.phase === 0 ? C.req : "rgba(79,70,229,0.45)";
      ctx.fill();
    }

    // Stream delivery particles out to consumers
    for (let i = outs.length - 1; i >= 0; i--) {
      const o = outs[i];
      o.t += dt * 1.1;
      if (o.t < 0) continue;
      const p = bez(bandOut(), conPort(o.dst), ease(Math.min(o.t, 1)));
      const color = o.fail ? C.fail : C.ev;
      const halo = o.fail ? "rgba(217,119,6,0.16)" : "rgba(16,185,129,0.16)";
      ctx.beginPath();
      ctx.arc(p.x, p.y, 4.5, 0, Math.PI * 2);
      ctx.fillStyle = color;
      ctx.fill();
      ctx.beginPath();
      ctx.arc(p.x, p.y, 9, 0, Math.PI * 2);
      ctx.fillStyle = halo;
      ctx.fill();
      if (o.t >= 1) outs.splice(i, 1);
    }

    services.forEach((s, i) => node(geo.left, geo.ys[i], s, "rgba(79,70,229,0.52)", C.req, "left"));
    consumers.forEach((s, i) => node(geo.right, geo.ys[i], s, "rgba(16,185,129,0.58)", C.ev, "right"));
  }

  layout();
  window.addEventListener("resize", layout);
  if (reducedMotion) {
    for (let k = 0; k < 4; k++) {
      segs.push({ x: 10 + k * (geo.compact ? 48 : 106), ev: events[k], fail: k === 2, off: 4812 + k });
    }
    (document.fonts ? document.fonts.ready : Promise.resolve()).then(() => draw(0));
    return;
  }
  if ("IntersectionObserver" in window) {
    new IntersectionObserver(([e]) => (running = e.isIntersecting)).observe(canvas);
  }
  (document.fonts ? document.fonts.ready : Promise.resolve()).then(() => requestAnimationFrame(frame));
})();

// The 3-pane live wire: three HTTP <-> Kafka <-> Service scenarios replayed in a loop or clicked on demand.
(function wire() {
  const caller = document.querySelector('[data-term="caller"]');
  const service = document.querySelector('[data-term="service"]');
  const log = document.querySelector("[data-log]");
  const buttons = [...document.querySelectorAll("[data-wire-step]")];
  if (!caller || !service || !log) return;

  const offsets = { "http.requests.orders": 4811, "http.results.orders": 4811, "orders.events": 2290 };
  const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;");
  const line = (cls, text) => `<span class="${cls}">${esc(text)}</span>\n`;
  const plain = (text) => esc(text) + "\n";

  const scenarios = [
    {
      callerReq: [
        line("req", "POST /orders HTTP/1.1"),
        plain("Host: orders.internal"),
        plain("Authorization: Bearer eyJhbGci…"),
        plain("Idempotency-Key: k-81f2"),
        plain(""),
        plain('{"customerId":"c-1042",'),
        plain(' "items":[{"sku":"A123","qty":2}]}'),
      ],
      serviceReq: [
        line("req", "POST /orders HTTP/1.1"),
        plain("X-Caller-Application: checkout"),
        plain("X-Request-Id: 01K7Q2…"),
        line("dim", "# Authorization stripped before Kafka"),
        plain(""),
        plain('{"customerId":"c-1042",'),
        plain(' "items":[{"sku":"A123","qty":2}]}'),
      ],
      serviceResp: [line("ok", "HTTP/1.1 201 Created"), plain("Location: /orders/ord_7Q2K")],
      callerResp: [
        line("ok", "HTTP/1.1 201 Created"),
        plain("Location: /orders/ord_7Q2K"),
        line("dim", "# exact bytes Service B returned"),
      ],
      command: "createOrder · Ed25519 signed (secrets stripped)",
      result: { text: "CreateOrderSucceeded (201)", cls: "" },
      event: "OrderCreated · key=ord_7Q2K (CloudEvent)",
    },
    {
      callerReq: [
        line("req", "POST /orders HTTP/1.1"),
        plain("Host: orders.internal"),
        plain("Idempotency-Key: k-90c4"),
        plain(""),
        plain('{"customerId":"c-2210","items":[]}'),
      ],
      serviceReq: [
        line("req", "POST /orders HTTP/1.1"),
        plain("X-Caller-Application: checkout"),
        plain(""),
        plain('{"customerId":"c-2210","items":[]}'),
      ],
      serviceResp: [line("ko", "HTTP/1.1 400 Bad Request"), plain('{"detail":"items must not be empty"}')],
      callerResp: [
        line("ko", "HTTP/1.1 400 Bad Request"),
        plain('{"detail":"items must not be empty"}'),
        line("dim", "# recorded as Failed — zero bogus OrderCreated"),
      ],
      command: "createOrder · Ed25519 signed",
      result: { text: "CreateOrderFailed (400) → audit/fraud", cls: "fail" },
      event: null,
    },
    {
      callerReq: [
        line("req", "POST /orders HTTP/1.1"),
        plain("Host: orders.internal"),
        plain("Idempotency-Key: k-81f2"),
        line("dim", "# retry after network timeout"),
      ],
      serviceReq: [
        line("dim", "# Service B NOT called a second time"),
        line("dim", "# deduplicated by Idempotency-Key k-81f2"),
      ],
      serviceResp: [],
      callerResp: [
        line("ok", "HTTP/1.1 201 Created"),
        plain("Idempotent-Replayed: true"),
        plain("Location: /orders/ord_7Q2K"),
      ],
      command: "createOrder · retry key=k-81f2 (deduplicated)",
      result: null,
      event: null,
    },
  ];

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  let runToken = 0;
  let currentIdx = 0;
  let manualHoldUntil = 0;

  function setActiveButton(idx) {
    buttons.forEach((btn, i) => {
      const active = i === idx;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-pressed", String(active));
    });
  }

  function append(topic, text, cls) {
    offsets[topic] += 1;
    const li = document.createElement("li");
    li.className = [cls, reducedMotion ? "" : "is-new"].filter(Boolean).join(" ");
    li.innerHTML = `<span class="off">${offsets[topic]}</span><span><span class="topic">${topic}</span><br>${esc(text)}</span>`;
    log.prepend(li);
    while (log.children.length > 6) log.lastElementChild.remove();
  }

  async function type(el, lines, step, token) {
    for (const l of lines) {
      if (token !== runToken) return false;
      el.innerHTML += l;
      if (step) await sleep(step);
    }
    return token === runToken;
  }

  async function play(idx, fast, token) {
    const s = scenarios[idx];
    const d = fast ? 0 : 1;
    setActiveButton(idx);
    caller.innerHTML = "";
    service.innerHTML = "";

    if (!(await type(caller, s.callerReq, 95 * d, token))) return;
    if (d) await sleep(420);
    if (token !== runToken) return;
    append("http.requests.orders", s.command);

    if (d) await sleep(580);
    if (!(await type(service, s.serviceReq, 80 * d, token))) return;
    if (d) await sleep(480);
    if (token !== runToken) return;

    if (s.serviceResp.length) {
      service.innerHTML += "\n";
      if (!(await type(service, s.serviceResp, 80 * d, token))) return;
      if (d) await sleep(420);
      if (token !== runToken) return;
    }

    if (s.result) append("http.results.orders", s.result.text, s.result.cls);
    if (s.event) {
      if (d) await sleep(380);
      if (token !== runToken) return;
      append("orders.events", s.event, "ev");
    }

    if (d) await sleep(420);
    if (token !== runToken) return;
    caller.innerHTML += "\n";
    await type(caller, s.callerResp, 95 * d, token);
  }

  buttons.forEach((btn) => {
    btn.addEventListener("click", () => {
      const idx = Number(btn.dataset.wireStep) || 0;
      currentIdx = idx;
      manualHoldUntil = Date.now() + 7000;
      const token = ++runToken;
      play(idx, reducedMotion, token);
    });
  });

  if (reducedMotion) {
    (async () => {
      const token = ++runToken;
      for (let k = scenarios.length - 1; k >= 0; k--) {
        await play(k, true, token);
      }
    })();
    return;
  }

  let visible = true;
  if ("IntersectionObserver" in window) {
    new IntersectionObserver(([e]) => (visible = e.isIntersecting)).observe(log);
  }

  (async function loop() {
    for (;;) {
      if (!visible || Date.now() < manualHoldUntil) {
        await sleep(450);
        continue;
      }
      const token = ++runToken;
      await play(currentIdx % scenarios.length, false, token);
      if (token !== runToken) continue;
      await sleep(3200);
      if (token === runToken) currentIdx = (currentIdx + 1) % scenarios.length;
    }
  })();
})();
