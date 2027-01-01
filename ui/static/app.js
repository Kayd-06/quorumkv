import * as THREE from "/vendor/three.module.min.js";

const state = {
  cluster: null,
  selectedNode: 1,
  filter: "all",
  events: [],
  reducedMotion: window.matchMedia("(prefers-reduced-motion: reduce)").matches,
  lastTerm: 0,
  demoFaults: false,
  cutSet: new Set(),
};

const $ = (id) => document.getElementById(id);

function showToast(msg) {
  const el = $("toast");
  el.textContent = msg;
  el.classList.remove("hidden");
  clearTimeout(showToast._t);
  showToast._t = setTimeout(() => el.classList.add("hidden"), 2600);
}

function linkKey(a, b) {
  return a < b ? a + "-" + b : b + "-" + a;
}

// =========================================================================
// 3D ORBITAL RING ENGINE (Vendored Three.js + Graceful 2D SVG Fallback)
// =========================================================================
class OrbitalScene {
  constructor(host, fallbackSvg) {
    this.host = host;
    this.fallbackSvg = fallbackSvg;
    this.useWebGL = false;
    this.nodes = new Map();     // id -> { group, body, collar, halo, label, pos, targetY }
    this.links = new Map();     // "a-b" -> { mesh, midX, a, b, cut }
    this.particles = [];        // active real-RPC flying projectiles
    this.yaw = 0.48;
    this.pitch = 0.52;
    this.dist = 13.5;
    this.dragging = false;
    this.dragMoved = false;
    this.lastPtr = { x: 0, y: 0 };

    try {
      this.initWebGL();
      this.useWebGL = true;
    } catch (e) {
      console.warn("WebGL unavailable, falling back to 2D SVG topology:", e);
      this.host.classList.add("hidden");
      this.fallbackSvg.classList.remove("hidden");
    }
  }

  initWebGL() {
    this.scene = new THREE.Scene();
    this.scene.background = null;

    const w = this.host.clientWidth || 800;
    const h = this.host.clientHeight || 520;
    this.camera = new THREE.PerspectiveCamera(42, w / h, 0.1, 100);
    this.updateCamera();

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, preserveDrawingBuffer: true });
    this.renderer.setSize(w, h);
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    this.host.appendChild(this.renderer.domElement);

    // Lighting: cool studio key + warm overhead accent + leader point light
    this.scene.add(new THREE.AmbientLight(0x8899aa, 0.65));
    const dir = new THREE.DirectionalLight(0xffffff, 1.1);
    dir.position.set(8, 14, 10);
    this.scene.add(dir);
    const rim = new THREE.DirectionalLight(0x38d9c0, 0.45);
    rim.position.set(-10, 6, -8);
    this.scene.add(rim);

    this.leaderLight = new THREE.PointLight(0xeba83a, 3.2, 12);
    this.leaderLight.position.set(0, 3, 0);
    this.scene.add(this.leaderLight);

    // Calibrated azimuthal ring stage
    const ringGeo = new THREE.RingGeometry(4.15, 4.35, 64);
    const ringMat = new THREE.MeshBasicMaterial({ color: 0x26303d, side: THREE.DoubleSide });
    const ring = new THREE.Mesh(ringGeo, ringMat);
    ring.rotation.x = -Math.PI / 2;
    ring.position.y = -0.02;
    this.scene.add(ring);

    const innerRing = new THREE.Mesh(
      new THREE.RingGeometry(1.1, 1.14, 48),
      new THREE.MeshBasicMaterial({ color: 0x1d2530, side: THREE.DoubleSide })
    );
    innerRing.rotation.x = -Math.PI / 2;
    this.scene.add(innerRing);

    // Degree tick marks around the perimeter
    const tickMat = new THREE.LineBasicMaterial({ color: 0x334052 });
    for (let i = 0; i < 36; i++) {
      const ang = (i / 36) * Math.PI * 2;
      const r0 = i % 3 === 0 ? 4.4 : 4.52;
      const r1 = 4.75;
      const pts = [
        new THREE.Vector3(Math.cos(ang) * r0, 0, Math.sin(ang) * r0),
        new THREE.Vector3(Math.cos(ang) * r1, 0, Math.sin(ang) * r1),
      ];
      this.scene.add(new THREE.Line(new THREE.BufferGeometry().setFromPoints(pts), tickMat));
    }

    this.raycaster = new THREE.Raycaster();
    this.pointer = new THREE.Vector2();

    const dom = this.renderer.domElement;
    dom.addEventListener("pointerdown", (e) => {
      this.dragging = true;
      this.dragMoved = false;
      this.lastPtr = { x: e.clientX, y: e.clientY };
    });
    window.addEventListener("pointermove", (e) => {
      if (!this.dragging) return;
      const dx = e.clientX - this.lastPtr.x;
      const dy = e.clientY - this.lastPtr.y;
      if (Math.abs(dx) + Math.abs(dy) > 3) this.dragMoved = true;
      this.yaw -= dx * 0.0065;
      this.pitch = Math.max(0.18, Math.min(1.38, this.pitch + dy * 0.0055));
      this.lastPtr = { x: e.clientX, y: e.clientY };
      this.updateCamera();
    });
    window.addEventListener("pointerup", (e) => {
      if (this.dragging && !this.dragMoved) this.handleClick(e);
      this.dragging = false;
    });
    dom.addEventListener("wheel", (e) => {
      e.preventDefault();
      this.dist = Math.max(7.5, Math.min(22, this.dist + e.deltaY * 0.008));
      this.updateCamera();
    }, { passive: false });

    window.addEventListener("resize", () => this.resize());
    this.animate();
  }

  resize() {
    if (!this.useWebGL) return;
    const w = this.host.clientWidth || 800;
    const h = this.host.clientHeight || 520;
    this.camera.aspect = w / h;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(w, h);
  }

  updateCamera() {
    if (!this.camera) return;
    const r = this.dist;
    this.camera.position.set(
      r * Math.cos(this.pitch) * Math.sin(this.yaw),
      r * Math.sin(this.pitch),
      r * Math.cos(this.pitch) * Math.cos(this.yaw)
    );
    this.camera.lookAt(0, 0.5, 0);
  }

  resetCamera() {
    this.yaw = 0.48;
    this.pitch = 0.52;
    this.dist = 13.5;
    this.updateCamera();
  }

  makeLabelSprite(text, color) {
    const canvas = document.createElement("canvas");
    canvas.width = 256;
    canvas.height = 64;
    const ctx = canvas.getContext("2d");
    ctx.fillStyle = "rgba(10,12,15,0.88)";
    ctx.fillRect(8, 10, 240, 44);
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.strokeRect(8, 10, 240, 44);
    ctx.fillStyle = color;
    ctx.font = "bold 22px monospace";
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(text, 128, 32);
    const tex = new THREE.CanvasTexture(canvas);
    const mat = new THREE.SpriteMaterial({ map: tex, transparent: true });
    const sp = new THREE.Sprite(mat);
    sp.scale.set(2.3, 0.58, 1);
    return sp;
  }

  syncCluster(cluster) {
    const nodeList = cluster.nodes || [];
    const n = Math.max(nodeList.length, 1);
    const radius = 4.25;

    if (!this.useWebGL) {
      this.renderSVG(nodeList, cluster.cut_links || []);
      return;
    }

    const activeIds = new Set(nodeList.map((x) => x.id));
    for (const [id, obj] of this.nodes.entries()) {
      if (!activeIds.has(id)) {
        this.scene.remove(obj.group);
        this.nodes.delete(id);
      }
    }

    let leaderPos = null;
    nodeList.forEach((nd, idx) => {
      const ang = (idx / n) * Math.PI * 2 - Math.PI / 2;
      const x = Math.cos(ang) * radius;
      const z = Math.sin(ang) * radius;

      let rec = this.nodes.get(nd.id);
      if (!rec) {
        const group = new THREE.Group();
        const body = new THREE.Mesh(
          new THREE.CylinderGeometry(0.62, 0.72, 1.5, 8),
          new THREE.MeshStandardMaterial({ color: 0x26303d, metalness: 0.55, roughness: 0.35 })
        );
        body.position.y = 0.75;
        body.userData = { type: "node", id: nd.id };
        group.add(body);

        const collar = new THREE.Mesh(
          new THREE.CylinderGeometry(0.65, 0.65, 0.14, 8),
          new THREE.MeshBasicMaterial({ color: 0x38d9c0 })
        );
        collar.position.y = 1.52;
        group.add(collar);

        const halo = new THREE.Mesh(
          new THREE.TorusGeometry(0.95, 0.04, 8, 32),
          new THREE.MeshBasicMaterial({ color: 0xeba83a })
        );
        halo.rotation.x = Math.PI / 2;
        halo.position.y = 1.7;
        halo.visible = false;
        group.add(halo);

        const label = this.makeLabelSprite("NODE " + nd.id, "#e6edf3");
        label.position.y = 2.45;
        group.add(label);

        this.scene.add(group);
        rec = { group, body, collar, halo, label, pos: new THREE.Vector3(x, 0, z), lastTag: "" };
        this.nodes.set(nd.id, rec);
      }

      rec.pos.set(x, 0, z);
      rec.group.position.set(x, 0, z);

      const isLeader = nd.alive && nd.role === "Leader";
      const isCand = nd.alive && (nd.role === "Candidate" || nd.role === "PreCandidate");
      const scaleY = !nd.alive ? 0.28 : isLeader ? 1.32 : 1.0;
      rec.body.scale.y = scaleY;
      rec.body.position.y = 0.75 * scaleY;
      rec.collar.position.y = 1.52 * scaleY;
      rec.halo.position.y = 1.52 * scaleY + 0.18;
      rec.halo.visible = isLeader;

      if (!nd.alive) {
        rec.body.material.color.setHex(0x1b1416);
        rec.body.material.emissive.setHex(0x3a0d0d);
        rec.collar.material.color.setHex(0xef4444);
      } else if (isLeader) {
        rec.body.material.color.setHex(0x3b2f1c);
        rec.body.material.emissive.setHex(0x52340a);
        rec.collar.material.color.setHex(0xeba83a);
        leaderPos = rec.pos;
      } else if (isCand) {
        rec.body.material.color.setHex(0x173136);
        rec.body.material.emissive.setHex(0x0b3a3a);
        rec.collar.material.color.setHex(0x38d9c0);
      } else {
        rec.body.material.color.setHex(0x202833);
        rec.body.material.emissive.setHex(nd.id === state.selectedNode ? 0x162230 : 0x000000);
        rec.collar.material.color.setHex(nd.id === state.selectedNode ? 0xe6edf3 : 0x4b5c72);
      }

      const tag = !nd.alive ? "N" + nd.id + " · DEAD" : "N" + nd.id + " · " + nd.role.toUpperCase();
      const col = !nd.alive ? "#ef4444" : isLeader ? "#eba83a" : isCand ? "#38d9c0" : "#cbd5e1";
      if (rec.lastTag !== tag + col) {
        rec.group.remove(rec.label);
        rec.label = this.makeLabelSprite(tag, col);
        rec.label.position.y = 1.52 * scaleY + 0.85;
        rec.group.add(rec.label);
        rec.lastTag = tag + col;
      }
    });

    if (leaderPos) {
      this.leaderLight.position.set(leaderPos.x, 3.6, leaderPos.z);
      this.leaderLight.intensity = 3.2;
    } else {
      this.leaderLight.intensity = 0.2;
    }

    // Rebuild / update inter-node clickable 3D links
    const expectedLinks = new Set();
    for (let i = 0; i < nodeList.length; i++) {
      for (let j = i + 1; j < nodeList.length; j++) {
        const a = nodeList[i].id;
        const b = nodeList[j].id;
        const key = linkKey(a, b);
        expectedLinks.add(key);
        const pa = this.nodes.get(a).pos;
        const pb = this.nodes.get(b).pos;
        const cut = state.cutSet.has(key);

        let lk = this.links.get(key);
        if (!lk) {
          const dir = new THREE.Vector3().subVectors(pb, pa);
          const len = dir.length();
          const cyl = new THREE.Mesh(
            new THREE.CylinderGeometry(0.055, 0.055, len, 6),
            new THREE.MeshBasicMaterial({ color: 0x263547, transparent: true, opacity: 0.55 })
          );
          cyl.position.copy(pa).add(pb).multiplyScalar(0.5);
          cyl.position.y = 0.22;
          cyl.quaternion.setFromUnitVectors(new THREE.Vector3(0, 1, 0), dir.clone().normalize());
          cyl.userData = { type: "link", a, b };
          this.scene.add(cyl);

          // Red cut marker at midpoint
          const cutX = new THREE.Mesh(
            new THREE.OctahedronGeometry(0.22, 0),
            new THREE.MeshBasicMaterial({ color: 0xef4444 })
          );
          cutX.position.copy(cyl.position);
          cutX.visible = false;
          cutX.userData = { type: "link", a, b };
          this.scene.add(cutX);

          lk = { mesh: cyl, cutX, a, b, len };
          this.links.set(key, lk);
        }

        // Update link geometry if ring size changed (e.g. Node 6 added)
        const dir = new THREE.Vector3().subVectors(pb, pa);
        const len = dir.length();
        lk.mesh.position.copy(pa).add(pb).multiplyScalar(0.5);
        lk.mesh.position.y = 0.22;
        lk.mesh.quaternion.setFromUnitVectors(new THREE.Vector3(0, 1, 0), dir.clone().normalize());
        lk.mesh.scale.set(1, len / lk.len, 1);
        lk.cutX.position.copy(lk.mesh.position);

        if (cut) {
          lk.mesh.material.color.setHex(0xef4444);
          lk.mesh.material.opacity = 0.85;
          lk.cutX.visible = true;
        } else {
          lk.mesh.material.color.setHex(0x283a4d);
          lk.mesh.material.opacity = 0.5;
          lk.cutX.visible = false;
        }
      }
    }
    for (const [key, lk] of this.links.entries()) {
      if (!expectedLinks.has(key)) {
        this.scene.remove(lk.mesh);
        this.scene.remove(lk.cutX);
        this.links.delete(key);
      }
    }
  }

  spawnParticle(ev) {
    if (!this.useWebGL || state.reducedMotion) return;
    const fromRec = this.nodes.get(ev.from);
    const toRec = this.nodes.get(ev.to);
    if (!fromRec || !toRec) return;
    if (this.particles.length > 70) return;

    let color = 0xeba83a;
    let geo;
    let dur = 520;
    if (ev.kind === "request_vote" || ev.kind === "pre_vote") {
      color = 0x38d9c0;
      geo = new THREE.OctahedronGeometry(0.18, 0);
      dur = 620;
    } else if (ev.kind === "install_snapshot") {
      color = 0x4ade80;
      geo = new THREE.TorusGeometry(0.24, 0.06, 6, 16);
      dur = 750;
    } else {
      color = ev.entries > 0 ? 0xfbbf24 : 0xd98a2b;
      geo = new THREE.SphereGeometry(ev.entries > 0 ? 0.17 : 0.11, 8, 8);
      dur = ev.entries > 0 ? 540 : 420;
    }

    const mesh = new THREE.Mesh(geo, new THREE.MeshBasicMaterial({ color }));
    this.scene.add(mesh);
    const p0 = fromRec.pos.clone().add(new THREE.Vector3(0, 1.35, 0));
    const p2 = toRec.pos.clone().add(new THREE.Vector3(0, 1.35, 0));
    const p1 = p0.clone().add(p2).multiplyScalar(0.5);
    p1.y += ev.kind === "install_snapshot" ? 2.4 : ev.kind === "request_vote" ? 1.85 : 1.15;

    const blocked = state.cutSet.has(linkKey(ev.from, ev.to));
    this.particles.push({ mesh, p0, p1, p2, start: performance.now(), dur: blocked ? dur * 0.55 : dur, maxT: blocked ? 0.5 : 1.0 });
  }

  handleClick(e) {
    const rect = this.renderer.domElement.getBoundingClientRect();
    this.pointer.x = ((e.clientX - rect.left) / rect.width) * 2 - 1;
    this.pointer.y = -((e.clientY - rect.top) / rect.height) * 2 + 1;
    this.raycaster.setFromCamera(this.pointer, this.camera);

    const targets = [];
    for (const rec of this.nodes.values()) targets.push(rec.body);
    for (const lk of this.links.values()) {
      targets.push(lk.mesh);
      if (lk.cutX.visible) targets.push(lk.cutX);
    }
    const hits = this.raycaster.intersectObjects(targets, false);
    if (!hits.length) return;
    const ud = hits[0].object.userData;
    if (ud.type === "node") {
      state.selectedNode = ud.id;
      renderInspector();
    } else if (ud.type === "link") {
      toggleLink(ud.a, ud.b);
    }
  }

  animate() {
    requestAnimationFrame(() => this.animate());
    const now = performance.now();

    if (!state.reducedMotion) {
      for (const rec of this.nodes.values()) {
        if (rec.halo.visible) rec.halo.rotation.z = now * 0.0014;
      }
      for (const lk of this.links.values()) {
        if (lk.cutX.visible) lk.cutX.rotation.y = now * 0.003;
      }
    }

    for (let i = this.particles.length - 1; i >= 0; i--) {
      const pt = this.particles[i];
      const rawT = (now - pt.start) / pt.dur;
      const t = rawT * (pt.maxT || 1.0);
      if (rawT >= 1) {
        this.scene.remove(pt.mesh);
        pt.mesh.geometry.dispose();
        pt.mesh.material.dispose();
        this.particles.splice(i, 1);
        continue;
      }
      const u = 1 - t;
      pt.mesh.position.set(
        u * u * pt.p0.x + 2 * u * t * pt.p1.x + t * t * pt.p2.x,
        u * u * pt.p0.y + 2 * u * t * pt.p1.y + t * t * pt.p2.y,
        u * u * pt.p0.z + 2 * u * t * pt.p1.z + t * t * pt.p2.z
      );
    }

    this.renderer.render(this.scene, this.camera);
  }

  renderSVG(nodeList, cutLinks) {
    const svg = this.fallbackSvg;
    const n = Math.max(nodeList.length, 1);
    const R = 140;
    const pos = new Map();
    nodeList.forEach((nd, i) => {
      const ang = (i / n) * Math.PI * 2 - Math.PI / 2;
      pos.set(nd.id, { x: Math.cos(ang) * R, y: Math.sin(ang) * R });
    });

    let html = '<circle cx="0" cy="0" r="' + R + '" fill="none" stroke="#26303d" stroke-width="1.5" />';
    for (let i = 0; i < nodeList.length; i++) {
      for (let j = i + 1; j < nodeList.length; j++) {
        const a = nodeList[i].id, b = nodeList[j].id;
        const pa = pos.get(a), pb = pos.get(b);
        const cut = state.cutSet.has(linkKey(a, b));
        html += '<line x1="' + pa.x + '" y1="' + pa.y + '" x2="' + pb.x + '" y2="' + pb.y +
          '" stroke="' + (cut ? '#ef4444' : '#283a4d') + '" stroke-width="' + (cut ? 2.5 : 1.5) +
          '" stroke-dasharray="' + (cut ? '6 4' : '') + '" />';
      }
    }
    nodeList.forEach((nd) => {
      const p = pos.get(nd.id);
      const stroke = !nd.alive ? '#ef4444' : nd.role === 'Leader' ? '#eba83a' : '#38d9c0';
      html += '<g transform="translate(' + p.x + ',' + p.y + ')">' +
        '<circle r="24" fill="#11151b" stroke="' + stroke + '" stroke-width="2.5" />' +
        '<text y="-2" text-anchor="middle" fill="#e6edf3" font-family="monospace" font-size="11" font-weight="bold">N' + nd.id + '</text>' +
        '<text y="12" text-anchor="middle" fill="' + stroke + '" font-family="monospace" font-size="8">' + (nd.alive ? nd.role.toUpperCase() : 'DEAD') + '</text>' +
        '</g>';
    });
    svg.innerHTML = html;
  }
}

const scene = new OrbitalScene($("scene-host"), $("fallback-svg"));

// =========================================================================
// STATE & UI RENDERING
// =========================================================================
function updateTermDrum(term) {
  const digits = String(term).padStart(3, "0").slice(-3).split("");
  $("term-digits").innerHTML = digits.map((d) => '<span class="digit">' + d + '</span>').join("");
  if (term !== state.lastTerm && state.lastTerm !== 0) {
    const drum = document.querySelector(".term-drum");
    drum.classList.remove("tick");
    void drum.offsetWidth;
    drum.classList.add("tick");
  }
  state.lastTerm = term;
}

function renderInspector() {
  const nodes = state.cluster?.nodes || [];
  const pills = $("node-pills");
  pills.innerHTML = nodes.map((nd) =>
    '<button class="npill ' + (nd.id === state.selectedNode ? 'active ' : '') + (!nd.alive ? 'dead' : '') +
    '" data-nid="' + nd.id + '">N' + nd.id + '</button>'
  ).join("");
  pills.querySelectorAll(".npill").forEach((btn) => {
    btn.onclick = () => {
      state.selectedNode = Number(btn.dataset.nid);
      renderInspector();
      if (state.cluster) scene.syncCluster(state.cluster);
    };
  });

  const nd = nodes.find((x) => x.id === state.selectedNode) || nodes[0];
  if (!nd) return;
  $("ins-id").textContent = "NODE " + nd.id + (nd.alive ? " (UP)" : " (KILLED)");
  $("ins-role").textContent = nd.alive ? nd.role.toUpperCase() : "OFFLINE";
  $("ins-term").textContent = String(nd.term);
  $("ins-idx").textContent = nd.commit_index + " / " + nd.last_index;
}

function renderLinkMatrix() {
  const nodes = state.cluster?.nodes || [];
  const wrap = $("link-matrix");
  const pairs = [];
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) {
      pairs.push([nodes[i].id, nodes[j].id]);
    }
  }
  wrap.innerHTML = pairs.map(([a, b]) => {
    const cut = state.cutSet.has(linkKey(a, b));
    return '<button class="lcell ' + (cut ? 'cut' : '') + '" data-a="' + a + '" data-b="' + b + '" ' +
      (state.demoFaults ? '' : 'disabled') + '>' + a + '↔' + b + '</button>';
  }).join("");
  wrap.querySelectorAll(".lcell").forEach((btn) => {
    btn.onclick = () => toggleLink(Number(btn.dataset.a), Number(btn.dataset.b));
  });
}

function renderKVTable() {
  const keys = state.cluster?.keys || [];
  $("kv-count").textContent = keys.length + " KEYS";
  $("kv-tbody").innerHTML = keys.length === 0
    ? '<tr><td colspan="3" style="color:#7c8798">No keys yet — write one above</td></tr>'
    : keys.map((k) =>
        '<tr><td>' + escapeHtml(k.key) + '</td><td>' + escapeHtml(k.value) +
        '</td><td><button class="kv-del" data-k="' + escapeHtml(k.key) + '">×</button></td></tr>'
      ).join("");
  $("kv-tbody").querySelectorAll(".kv-del").forEach((btn) => {
    btn.onclick = () => apiPost("/api/control/delete", { key: btn.dataset.k }, "Deleted " + btn.dataset.k);
  });
}

function renderLogs() {
  const nodes = state.cluster?.nodes || [];
  const host = $("log-rows");
  host.innerHTML = nodes.map((nd) => {
    const cls = !nd.alive ? "dead" : nd.role === "Leader" ? "leader" : "";
    const entries = (nd.log_entries || []).slice(-14);
    const tape = entries.length === 0
      ? '<span style="color:#7c8798;font-size:10px">— empty —</span>'
      : entries.map((e) =>
          '<div class="lentry ' + (e.committed ? 'committed' : 'uncommitted') + '">' +
          '<span class="le-idx">#' + e.index + ' T' + e.term + '</span>' + escapeHtml(e.summary) + '</div>'
        ).join("");
    return '<div class="log-row"><div class="log-node-tag ' + cls + '">N' + nd.id + ' [' + (nd.alive ? nd.role.slice(0, 4).toUpperCase() : 'DEAD') + ']</div><div class="log-tape">' + tape + '</div></div>';
  }).join("");
}

function renderTimeline() {
  const list = $("timeline-list");
  const filtered = state.events.filter((ev) => {
    if (state.filter === "all") return true;
    if (state.filter === "append") return ev.kind === "append_entries";
    if (state.filter === "vote") return ev.kind === "request_vote" || ev.kind === "pre_vote";
    if (state.filter === "snap") return ev.kind === "install_snapshot";
    if (state.filter === "fault") return ev.kind === "fault" || ev.kind === "role_change";
    return true;
  }).slice(-60).reverse();

  list.innerHTML = filtered.map((ev) => {
    const d = new Date(ev.time_ms || Date.now());
    const ts = d.toTimeString().slice(0, 8) + "." + String(d.getMilliseconds()).padStart(3, "0");
    const cls = ev.kind === "append_entries" ? "append"
      : (ev.kind === "request_vote" || ev.kind === "pre_vote") ? "vote"
      : ev.kind === "install_snapshot" ? "snap"
      : ev.kind === "fault" ? "fault" : "role";
    const desc = ev.detail || (ev.from && ev.to
      ? "N" + ev.from + " → N" + ev.to + " (term " + ev.term + (ev.entries ? ", " + ev.entries + " ents" : "") + ")"
      : "N" + ev.from + " " + (ev.role || "") + " term=" + ev.term);
    return '<div class="ev-line"><span class="ev-ts">' + ts + '</span><span class="ev-kind ' + cls + '">' + ev.kind.toUpperCase() + '</span><span>' + escapeHtml(desc) + '</span></div>';
  }).join("");
}

function escapeHtml(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function applyClusterSnapshot(snap) {
  state.cluster = snap;
  state.demoFaults = !!snap.demo_faults;
  state.cutSet = new Set((snap.cut_links || []).map((l) => linkKey(l.a, l.b)));

  const badge = $("fault-badge");
  badge.textContent = state.demoFaults ? "DEMO FAULTS: ARMED" : "READ-ONLY";
  badge.classList.toggle("armed", state.demoFaults);
  document.querySelectorAll(".fault-only").forEach((el) => { el.disabled = !state.demoFaults; });

  const nodes = snap.nodes || [];
  let maxTerm = 0, maxCommit = 0, maxApplied = 0, leaderId = 0, alive = 0;
  for (const nd of nodes) {
    if (nd.term > maxTerm) maxTerm = nd.term;
    if (nd.commit_index > maxCommit) maxCommit = nd.commit_index;
    if (nd.applied_index > maxApplied) maxApplied = nd.applied_index;
    if (nd.alive) alive++;
    if (nd.alive && nd.role === "Leader") leaderId = nd.id;
  }

  updateTermDrum(maxTerm);
  $("m-leader").textContent = leaderId ? "NODE " + leaderId : "ELECTING";
  $("m-commit").textContent = String(maxCommit);
  $("m-applied").textContent = String(maxApplied);
  $("m-tput").textContent = (snap.throughput_ops_sec || 0).toFixed(1) + " ops/s";
  const qEl = $("m-quorum");
  const quorumNeeded = Math.floor(nodes.length / 2) + 1;
  qEl.textContent = alive + "/" + nodes.length;
  qEl.className = "m-v " + (alive >= quorumNeeded ? "ok" : "warn");

  scene.syncCluster(snap);
  renderInspector();
  renderLinkMatrix();
  renderKVTable();
  renderLogs();
}

// =========================================================================
// API CONTROLS & SSE STREAM
// =========================================================================
async function apiPost(url, body, okMsg) {
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      showToast("ERR: " + (data.error || res.statusText));
      return;
    }
    if (okMsg) showToast(okMsg);
    await pollCluster();
  } catch (e) {
    showToast("ERR: " + e.message);
  }
}

function toggleLink(a, b) {
  if (!state.demoFaults) {
    showToast("Demo faults disabled (launch with qkvdemo or --demo-faults)");
    return;
  }
  const cut = !state.cutSet.has(linkKey(a, b));
  apiPost("/api/control/partition", { a, b, cut }, (cut ? "Cut link " : "Healed link ") + a + "↔" + b);
}

async function pollCluster() {
  try {
    const res = await fetch("/api/cluster");
    if (res.ok) applyClusterSnapshot(await res.json());
  } catch (_) {}
}

function connectSSE() {
  const es = new EventSource("/api/events");
  es.onopen = () => $("sse-led").classList.add("live");
  es.onerror = () => $("sse-led").classList.remove("live");
  es.onmessage = (msg) => {
    try {
      const ev = JSON.parse(msg.data);
      state.events.push(ev);
      if (state.events.length > 240) state.events.shift();
      if (ev.from && ev.to) scene.spawnParticle(ev);
      renderTimeline();
    } catch (_) {}
  };
}

// Wire controls
$("btn-kill").onclick = () => apiPost("/api/control/kill", { node_id: state.selectedNode }, "SIGKILL sent to Node " + state.selectedNode);
$("btn-restart").onclick = () => apiPost("/api/control/restart", { node_id: state.selectedNode }, "Restarting Node " + state.selectedNode);
$("btn-transfer").onclick = () => apiPost("/api/control/transfer-leader", { target_id: state.selectedNode }, "Leadership transfer → Node " + state.selectedNode);
$("btn-heal-all").onclick = () => apiPost("/api/control/heal-all", {}, "All network partitions healed");
$("btn-maj-split").onclick = () => apiPost("/api/control/majority-split", {}, "Applied majority/minority split [1,2,3]|[4,5]");
$("btn-isolate-leader").onclick = () => apiPost("/api/control/isolate-leader", {}, "Isolated current leader");
$("btn-add-6").onclick = () => apiPost("/api/control/add-member", { node_id: 6 }, "Joining Node 6 as learner → voter");
$("btn-rem-6").onclick = () => apiPost("/api/control/remove-member", { node_id: 6 }, "Removing Node 6 from cluster");
$("btn-reset-cam").onclick = () => scene.resetCamera();

const rmBtn = $("btn-reduced-motion");
const syncRM = () => { rmBtn.textContent = state.reducedMotion ? "MOTION: REDUCED" : "MOTION: ON"; };
syncRM();
rmBtn.onclick = () => { state.reducedMotion = !state.reducedMotion; syncRM(); };

$("kv-form").onsubmit = async (e) => {
  e.preventDefault();
  const key = $("kv-key").value.trim();
  const value = $("kv-val").value.trim();
  if (!key) return;
  await apiPost("/api/control/put", { key, value }, "PUT " + key + "=" + value);
  $("kv-key").value = "";
  $("kv-val").value = "";
};

$("filter-bar").querySelectorAll(".fbtn").forEach((btn) => {
  btn.onclick = () => {
    $("filter-bar").querySelectorAll(".fbtn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.filter = btn.dataset.filter;
    renderTimeline();
  };
});

pollCluster();
setInterval(pollCluster, 750);
connectSSE();
