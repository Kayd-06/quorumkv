import * as THREE from "/vendor/three.module.min.js";

const state = {
  cluster: null,
  selectedNode: 1,
  activeTab: null,
  filter: "all",
  events: [],
  reducedMotion: window.matchMedia("(prefers-reduced-motion: reduce)").matches,
  demoFaults: false,
  cutSet: new Set(),
  inIntro: location.hash !== "#cluster",
  introProgress: 0,
  lastTerm: 0,
  lastCommit: 0,
  lastLeader: 0,
};

const $ = (id) => document.getElementById(id);

function linkKey(a, b) { return a < b ? a + "-" + b : b + "-" + a; }
function escapeHtml(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
function showToast(msg) {
  const el = $("toast");
  el.textContent = msg;
  el.classList.remove("hidden");
  clearTimeout(showToast._t);
  showToast._t = setTimeout(() => el.classList.add("hidden"), 2500);
}

// =========================================================================
// STUDIO PBR 3D ENGINE (Vendored Three.js r169 + Soft Shadows + Springs)
// =========================================================================
class StudioRaftScene {
  constructor(host, fallbackSvg) {
    this.host = host;
    this.fallbackSvg = fallbackSvg;
    this.useWebGL = false;
    this.nodes = new Map();
    this.links = new Map();
    this.particles = [];
    this.ripples = [];

    // Spring-damped camera state
    this.cam = {
      yaw: 0.55, targetYaw: 0.55,
      pitch: 0.44, targetPitch: 0.44,
      dist: 12.8, targetDist: 12.8,
      look: new THREE.Vector3(0, 0.7, 0),
      targetLook: new THREE.Vector3(0, 0.7, 0),
      pulse: 0,
    };
    this.dragging = false;
    this.dragMoved = false;
    this.lastPtr = { x: 0, y: 0 };
    this.hovered = null;

    try {
      this.initWebGL();
      this.useWebGL = true;
    } catch (e) {
      console.warn("WebGL unavailable, falling back to 2D SVG:", e);
      this.host.classList.add("hidden");
      this.fallbackSvg.classList.remove("hidden");
    }
  }

  buildStudioEnv() {
    const pmrem = new THREE.PMREMGenerator(this.renderer);
    const envScene = new THREE.Scene();
    envScene.background = new THREE.Color(0xf2efe9);
    const topPanel = new THREE.Mesh(
      new THREE.PlaneGeometry(24, 24),
      new THREE.MeshBasicMaterial({ color: 0xffffff, side: THREE.DoubleSide })
    );
    topPanel.position.set(0, 12, 0);
    topPanel.rotation.x = Math.PI / 2;
    envScene.add(topPanel);

    const warmPanel = new THREE.Mesh(
      new THREE.PlaneGeometry(14, 10),
      new THREE.MeshBasicMaterial({ color: 0xffe4cc, side: THREE.DoubleSide })
    );
    warmPanel.position.set(12, 5, 6);
    warmPanel.lookAt(0, 0, 0);
    envScene.add(warmPanel);

    const coolPanel = new THREE.Mesh(
      new THREE.PlaneGeometry(14, 10),
      new THREE.MeshBasicMaterial({ color: 0xdbe9f4, side: THREE.DoubleSide })
    );
    coolPanel.position.set(-12, 6, -6);
    coolPanel.lookAt(0, 0, 0);
    envScene.add(coolPanel);

    const rt = pmrem.fromScene(envScene, 0.04);
    pmrem.dispose();
    return rt.texture;
  }

  makeGlowSprite(rgbaCenter, rgbaMid) {
    const c = document.createElement("canvas");
    c.width = 128; c.height = 128;
    const ctx = c.getContext("2d");
    const g = ctx.createRadialGradient(64, 64, 6, 64, 64, 60);
    g.addColorStop(0, rgbaCenter);
    g.addColorStop(0.45, rgbaMid);
    g.addColorStop(1, "rgba(212, 93, 42, 0)");
    ctx.fillStyle = g;
    ctx.fillRect(0, 0, 128, 128);
    const tex = new THREE.CanvasTexture(c);
    return new THREE.Sprite(new THREE.SpriteMaterial({ map: tex, transparent: true, depthWrite: false, blending: THREE.NormalBlending }));
  }

  initWebGL() {
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color(0xf2efe9);
    this.scene.fog = new THREE.FogExp2(0xf2efe9, 0.0175);

    const w = this.host.clientWidth || window.innerWidth;
    const h = this.host.clientHeight || window.innerHeight;
    this.camera = new THREE.PerspectiveCamera(38, w / h, 0.1, 120);

    this.renderer = new THREE.WebGLRenderer({ antialias: true, powerPreference: "high-performance", preserveDrawingBuffer: true });
    this.renderer.setSize(w, h);
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    this.renderer.shadowMap.enabled = true;
    this.renderer.shadowMap.type = THREE.PCFSoftShadowMap;
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    this.renderer.toneMappingExposure = 1.08;
    this.host.appendChild(this.renderer.domElement);

    this.scene.environment = this.buildStudioEnv();

    // Studio 3-point lighting: Hemisphere sky/ground + soft shadow key + warm rim
    this.scene.add(new THREE.HemisphereLight(0xffffff, 0xd8d1c5, 0.85));

    const key = new THREE.DirectionalLight(0xfffaf2, 1.55);
    key.position.set(8, 15, 9);
    key.castShadow = true;
    key.shadow.mapSize.set(2048, 2048);
    key.shadow.camera.near = 2;
    key.shadow.camera.far = 36;
    const d = 9.5;
    key.shadow.camera.left = -d; key.shadow.camera.right = d;
    key.shadow.camera.top = d; key.shadow.camera.bottom = -d;
    key.shadow.bias = -0.0005;
    key.shadow.radius = 4;
    this.scene.add(key);

    const rim = new THREE.DirectionalLight(0xd9e8f5, 0.75);
    rim.position.set(-10, 7, -8);
    this.scene.add(rim);

    this.leaderLight = new THREE.PointLight(0xe57a3c, 0, 10, 1.6);
    this.leaderLight.position.set(0, 3.2, 0);
    this.scene.add(this.leaderLight);

    // Architectural studio ground plane catching soft contact shadows
    const floor = new THREE.Mesh(
      new THREE.PlaneGeometry(120, 120),
      new THREE.MeshStandardMaterial({ color: 0xf2efe9, roughness: 0.92, metalness: 0.0 })
    );
    floor.rotation.x = -Math.PI / 2;
    floor.position.y = -0.04;
    floor.receiveShadow = true;
    this.scene.add(floor);

    // Refined matte ceramic pedestal ring with brushed titanium inlays
    const plinth = new THREE.Mesh(
      new THREE.CylinderGeometry(5.55, 5.75, 0.14, 72),
      new THREE.MeshStandardMaterial({ color: 0xe8e3d9, roughness: 0.78, metalness: 0.05 })
    );
    plinth.position.y = -0.01;
    plinth.receiveShadow = true;
    this.scene.add(plinth);

    const track = new THREE.Mesh(
      new THREE.RingGeometry(3.85, 4.35, 72),
      new THREE.MeshStandardMaterial({ color: 0xddd7cb, roughness: 0.6, metalness: 0.12, side: THREE.DoubleSide })
    );
    track.rotation.x = -Math.PI / 2;
    track.position.y = 0.065;
    track.receiveShadow = true;
    this.scene.add(track);

    const inlay = new THREE.Mesh(
      new THREE.TorusGeometry(4.1, 0.016, 12, 96),
      new THREE.MeshStandardMaterial({ color: 0x9aa0a6, metalness: 0.85, roughness: 0.25 })
    );
    inlay.rotation.x = Math.PI / 2;
    inlay.position.y = 0.072;
    this.scene.add(inlay);

    const centerDisc = new THREE.Mesh(
      new THREE.CylinderGeometry(0.85, 0.92, 0.06, 48),
      new THREE.MeshStandardMaterial({ color: 0xe3ddd1, roughness: 0.72, metalness: 0.08 })
    );
    centerDisc.position.y = 0.05;
    centerDisc.receiveShadow = true;
    this.scene.add(centerDisc);

    this.raycaster = new THREE.Raycaster();
    this.pointer = new THREE.Vector2();

    const dom = this.renderer.domElement;
    dom.addEventListener("pointerdown", (e) => {
      if (state.inIntro) return;
      this.dragging = true;
      this.dragMoved = false;
      this.lastPtr = { x: e.clientX, y: e.clientY };
    });
    window.addEventListener("pointermove", (e) => {
      if (state.inIntro) return;
      if (this.dragging) {
        const dx = e.clientX - this.lastPtr.x;
        const dy = e.clientY - this.lastPtr.y;
        if (Math.abs(dx) + Math.abs(dy) > 3) this.dragMoved = true;
        this.cam.targetYaw -= dx * 0.006;
        this.cam.targetPitch = Math.max(0.16, Math.min(1.32, this.cam.targetPitch + dy * 0.005));
        this.lastPtr = { x: e.clientX, y: e.clientY };
        $("hover-tip").classList.add("hidden");
      } else {
        this.handleHover(e);
      }
    });
    window.addEventListener("pointerup", (e) => {
      if (this.dragging && !this.dragMoved && !state.inIntro) this.handleClick(e);
      this.dragging = false;
    });
    dom.addEventListener("wheel", (e) => {
      if (state.inIntro) return;
      e.preventDefault();
      this.cam.targetDist = Math.max(6.8, Math.min(20, this.cam.targetDist + e.deltaY * 0.007));
    }, { passive: false });

    window.addEventListener("resize", () => this.resize());
    this.lastFrame = performance.now();
    this.animate();
  }

  resize() {
    if (!this.useWebGL) return;
    const w = this.host.clientWidth || window.innerWidth;
    const h = this.host.clientHeight || window.innerHeight;
    this.camera.aspect = w / h;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(w, h);
    if (!state.inIntro) this.resetCamera();
  }

  responsiveDist(base) {
    const w = this.host.clientWidth || window.innerWidth;
    const h = this.host.clientHeight || window.innerHeight;
    const aspect = w / Math.max(1, h);
    if (aspect < 1.0) return base * (1.0 / Math.max(0.52, aspect));
    return base;
  }

  setIntroCamera(progress) {
    const p = Math.max(0, Math.min(1, progress));
    if (p < 0.33) {
      const t = p / 0.33;
      this.cam.targetYaw = 0.58 + t * 0.42;
      this.cam.targetPitch = 0.42 + t * 0.08;
      this.cam.targetDist = this.responsiveDist(15.2 - t * 1.4);
      this.cam.targetLook.set(-2.4, 0.55, 0.3);
    } else if (p < 0.66) {
      const t = (p - 0.33) / 0.33;
      this.cam.targetYaw = 1.0 + t * 0.62;
      this.cam.targetPitch = 0.50 + t * 0.48;
      this.cam.targetDist = this.responsiveDist(13.8 + t * 1.8);
      this.cam.targetLook.set(-2.0, 0.45, 0.2);
    } else {
      const t = (p - 0.66) / 0.34;
      this.cam.targetYaw = 1.62 - t * 1.07;
      this.cam.targetPitch = 0.98 - t * 0.52;
      this.cam.targetDist = this.responsiveDist(15.6 - t * 2.2);
      this.cam.targetLook.set(-2.0 * (1 - t), 0.65, 0.2 * (1 - t));
    }
  }

  resetCamera() {
    this.cam.targetYaw = 0.55;
    this.cam.targetPitch = 0.46;
    this.cam.targetDist = this.responsiveDist(13.4);
    this.cam.targetLook.set(0, 0.65, 0);
  }

  focusNode(id) {
    const rec = this.nodes.get(id);
    if (!rec) return;
    this.cam.targetLook.set(rec.pos.x * 0.65, 1.05, rec.pos.z * 0.65);
    this.cam.targetDist = 9.2;
    this.cam.targetPitch = 0.38;
  }

  pulseCamera() {
    if (!state.reducedMotion) this.cam.pulse = 0.42;
  }

  spawnRipple(pos, colorHex, maxRadius = 4.6, y = 0.14) {
    if (!this.useWebGL || state.reducedMotion) return;
    const mesh = new THREE.Mesh(
      new THREE.RingGeometry(0.42, 0.55, 48),
      new THREE.MeshBasicMaterial({ color: colorHex, transparent: true, opacity: 0.65, side: THREE.DoubleSide, depthWrite: false })
    );
    mesh.rotation.x = -Math.PI / 2;
    mesh.position.set(pos.x, y, pos.z);
    this.scene.add(mesh);
    this.ripples.push({ mesh, start: performance.now(), dur: 1100, maxScale: maxRadius / 0.5 });
  }

  makeMonolith(id) {
    const root = new THREE.Group();

    // Recessed floor socket ring (stays fixed on the ceramic pedestal)
    const socket = new THREE.Mesh(
      new THREE.CylinderGeometry(0.84, 0.88, 0.08, 32),
      new THREE.MeshStandardMaterial({ color: 0xc9c2b5, metalness: 0.35, roughness: 0.45 })
    );
    socket.position.y = 0.08;
    socket.receiveShadow = true;
    root.add(socket);

    // Moving monolith assembly (springs up for Leader, sinks into socket when killed)
    const bodyGroup = new THREE.Group();
    root.add(bodyGroup);

    const metalDark = new THREE.MeshStandardMaterial({ color: 0x26292e, metalness: 0.72, roughness: 0.32 });
    const metalBrush = new THREE.MeshStandardMaterial({ color: 0x8e959e, metalness: 0.82, roughness: 0.24 });

    // Chamfered machined base plinth
    const base = new THREE.Mesh(new THREE.CylinderGeometry(0.68, 0.76, 0.28, 8), metalDark);
    base.position.y = 0.24;
    base.castShadow = true;
    base.receiveShadow = true;
    base.userData = { type: "node", id };
    bodyGroup.add(base);

    // 4 sculpted architectural vertical fins framing the glass core
    for (let k = 0; k < 4; k++) {
      const ang = (k / 4) * Math.PI * 2 + Math.PI / 4;
      const fin = new THREE.Mesh(new THREE.BoxGeometry(0.14, 1.48, 0.14), metalDark);
      fin.position.set(Math.cos(ang) * 0.46, 1.08, Math.sin(ang) * 0.46);
      fin.rotation.y = -ang;
      fin.castShadow = true;
      fin.userData = { type: "node", id };
      bodyGroup.add(fin);
    }

    // Frosted physical glass chamber
    const glass = new THREE.Mesh(
      new THREE.CylinderGeometry(0.46, 0.46, 1.38, 24),
      new THREE.MeshPhysicalMaterial({
        color: 0xffffff,
        roughness: 0.16,
        metalness: 0.05,
        transparent: true,
        opacity: 0.36,
        clearcoat: 1.0,
        clearcoatRoughness: 0.12,
      })
    );
    glass.position.y = 1.08;
    glass.userData = { type: "node", id };
    bodyGroup.add(glass);

    // Inner glowing crystal core (reflects role & health)
    const coreMat = new THREE.MeshStandardMaterial({
      color: 0x7c8794,
      emissive: 0x4b5563,
      emissiveIntensity: 0.5,
      roughness: 0.18,
      metalness: 0.15,
    });
    const core = new THREE.Mesh(new THREE.OctahedronGeometry(0.28, 1), coreMat);
    core.scale.set(1, 1.95, 1);
    core.position.y = 1.08;
    core.userData = { type: "node", id };
    bodyGroup.add(core);

    // Subtle localized bloom sprite (visible only on Leader / Candidate)
    const glow = this.makeGlowSprite("rgba(224, 104, 52, 0.34)", "rgba(224, 104, 52, 0.12)");
    glow.position.y = 1.12;
    glow.scale.set(2.6, 2.6, 1);
    glow.visible = false;
    bodyGroup.add(glow);

    // Machined brushed-titanium top cap
    const cap = new THREE.Mesh(new THREE.CylinderGeometry(0.58, 0.64, 0.18, 8), metalBrush);
    cap.position.y = 1.88;
    cap.castShadow = true;
    cap.userData = { type: "node", id };
    bodyGroup.add(cap);

    // Delicate brass gimbal crown (Leader only)
    const crown = new THREE.Mesh(
      new THREE.TorusGeometry(0.76, 0.028, 12, 48),
      new THREE.MeshStandardMaterial({ color: 0xd45d2a, metalness: 0.88, roughness: 0.22, emissive: 0xd45d2a, emissiveIntensity: 0.35 })
    );
    crown.rotation.x = Math.PI / 2;
    crown.position.y = 2.15;
    crown.visible = false;
    bodyGroup.add(crown);

    // Clean minimal floating badge
    const badge = this.makeNodeBadge("N" + id, "Follower", "#5c6168");
    badge.position.y = 2.68;
    bodyGroup.add(badge);

    // Hitbox for smooth hover/click
    const hit = new THREE.Mesh(
      new THREE.CylinderGeometry(0.8, 0.8, 2.2, 12),
      new THREE.MeshBasicMaterial({ visible: false })
    );
    hit.position.y = 1.1;
    hit.userData = { type: "node", id };
    bodyGroup.add(hit);

    return { root, bodyGroup, core, coreMat, glow, crown, badge, hit, lift: 0, liftVel: 0, targetLift: 0, pos: new THREE.Vector3(), lastBadge: "" };
  }

  makeNodeBadge(num, role, accentHex) {
    const c = document.createElement("canvas");
    c.width = 256; c.height = 68;
    const ctx = c.getContext("2d");
    // Frosted rounded pill
    ctx.fillStyle = "rgba(252, 250, 246, 0.90)";
    ctx.strokeStyle = "rgba(26, 28, 30, 0.14)";
    ctx.lineWidth = 2;
    ctx.beginPath();
    ctx.roundRect(18, 12, 220, 44, 22);
    ctx.fill();
    ctx.stroke();

    // Accent dot
    ctx.fillStyle = accentHex;
    ctx.beginPath();
    ctx.arc(46, 34, 6, 0, Math.PI * 2);
    ctx.fill();

    ctx.fillStyle = "#1a1c1e";
    ctx.font = "600 20px sans-serif";
    ctx.textBaseline = "middle";
    ctx.fillText(num + " · " + role, 64, 35);

    const tex = new THREE.CanvasTexture(c);
    tex.anisotropy = 4;
    const sp = new THREE.Sprite(new THREE.SpriteMaterial({ map: tex, transparent: true }));
    sp.scale.set(1.62, 0.43, 1);
    return sp;
  }

  syncCluster(cluster) {
    const nodeList = cluster.nodes || [];
    const n = Math.max(nodeList.length, 1);
    const radius = 4.1;

    if (!this.useWebGL) {
      this.renderSVG(nodeList);
      return;
    }

    const activeIds = new Set(nodeList.map((x) => x.id));
    for (const [id, rec] of this.nodes.entries()) {
      if (!activeIds.has(id)) {
        this.scene.remove(rec.root);
        this.nodes.delete(id);
      }
    }

    let leaderRec = null;
    nodeList.forEach((nd, idx) => {
      const ang = (idx / n) * Math.PI * 2 - Math.PI / 2;
      const x = Math.cos(ang) * radius;
      const z = Math.sin(ang) * radius;

      let rec = this.nodes.get(nd.id);
      if (!rec) {
        rec = this.makeMonolith(nd.id);
        this.scene.add(rec.root);
        this.nodes.set(nd.id, rec);
      }
      rec.pos.set(x, 0, z);
      rec.root.position.set(x, 0, z);
      rec.data = nd;

      const isLeader = nd.alive && nd.role === "Leader";
      const isCand = nd.alive && (nd.role === "Candidate" || nd.role === "PreCandidate");

      rec.targetLift = !nd.alive ? -1.32 : isLeader ? 0.38 : isCand ? 0.16 : 0.0;
      rec.crown.visible = isLeader;
      rec.glow.visible = isLeader || isCand;

      if (!nd.alive) {
        rec.coreMat.color.setHex(0x3a3233);
        rec.coreMat.emissive.setHex(0xc83e37);
        rec.coreMat.emissiveIntensity = 0.25;
      } else if (isLeader) {
        rec.coreMat.color.setHex(0xf59e56);
        rec.coreMat.emissive.setHex(0xd45d2a);
        rec.coreMat.emissiveIntensity = 1.9;
        leaderRec = rec;
      } else if (isCand) {
        rec.coreMat.color.setHex(0x38b6c7);
        rec.coreMat.emissive.setHex(0x0f8596);
        rec.coreMat.emissiveIntensity = 1.6;
      } else {
        rec.coreMat.color.setHex(0x94a3b8);
        rec.coreMat.emissive.setHex(nd.id === state.selectedNode ? 0x3b82f6 : 0x475569);
        rec.coreMat.emissiveIntensity = nd.id === state.selectedNode ? 0.65 : 0.28;
      }

      const roleLabel = !nd.alive ? "Offline" : nd.role === "PreCandidate" ? "Pre-Vote" : nd.role;
      const dotCol = !nd.alive ? "#c83e37" : isLeader ? "#d45d2a" : isCand ? "#0f8596" : "#64748b";
      const bKey = roleLabel + dotCol;
      if (rec.lastBadge !== bKey) {
        rec.bodyGroup.remove(rec.badge);
        rec.badge = this.makeNodeBadge("N" + nd.id, roleLabel, dotCol);
        rec.badge.position.y = 2.68;
        rec.bodyGroup.add(rec.badge);
        rec.lastBadge = bKey;
      }
    });

    if (leaderRec) {
      this.leaderLight.position.set(leaderRec.pos.x, 3.0, leaderRec.pos.z);
      this.leaderLight.intensity = 2.4;
    } else {
      this.leaderLight.intensity = 0;
    }

    // Two-half physical conduits that visibly tear apart on cut and re-knit on heal
    const expectedLinks = new Set();
    for (let i = 0; i < nodeList.length; i++) {
      for (let j = i + 1; j < nodeList.length; j++) {
        const a = nodeList[i].id, b = nodeList[j].id;
        const key = linkKey(a, b);
        expectedLinks.add(key);
        const pa = this.nodes.get(a).pos;
        const pb = this.nodes.get(b).pos;
        const cut = state.cutSet.has(key);

        let lk = this.links.get(key);
        if (!lk) {
          const mat = new THREE.MeshStandardMaterial({ color: 0xb7b0a4, metalness: 0.65, roughness: 0.35 });
          const halfA = new THREE.Mesh(new THREE.CylinderGeometry(0.032, 0.032, 1, 8), mat.clone());
          const halfB = new THREE.Mesh(new THREE.CylinderGeometry(0.032, 0.032, 1, 8), mat.clone());
          const fracture = new THREE.Mesh(
            new THREE.TorusGeometry(0.18, 0.03, 8, 24),
            new THREE.MeshBasicMaterial({ color: 0xc83e37 })
          );
          fracture.rotation.x = Math.PI / 2;
          fracture.visible = false;

          // Invisible wider click cylinder for effortless link clicking
          const hit = new THREE.Mesh(
            new THREE.CylinderGeometry(0.18, 0.18, 1, 6),
            new THREE.MeshBasicMaterial({ visible: false })
          );
          halfA.userData = { type: "link", a, b };
          halfB.userData = { type: "link", a, b };
          fracture.userData = { type: "link", a, b };
          hit.userData = { type: "link", a, b };

          this.scene.add(halfA, halfB, fracture, hit);
          lk = { halfA, halfB, fracture, hit, a, b, tear: 0, tearTarget: 0 };
          this.links.set(key, lk);
        }

        lk.pa = pa.clone();
        lk.pb = pb.clone();
        lk.tearTarget = cut ? 1 : 0;
      }
    }
    for (const [key, lk] of this.links.entries()) {
      if (!expectedLinks.has(key)) {
        this.scene.remove(lk.halfA, lk.halfB, lk.fracture, lk.hit);
        this.links.delete(key);
      }
    }
  }

  spawnParticle(ev) {
    if (!this.useWebGL || state.reducedMotion) return;
    const fromRec = this.nodes.get(ev.from);
    const toRec = this.nodes.get(ev.to);
    if (!fromRec || !toRec) return;
    if (this.particles.length > 64) return;

    const isVote = ev.kind === "request_vote" || ev.kind === "pre_vote";
    const isSnap = ev.kind === "install_snapshot";

    if (isVote) {
      this.spawnRipple(fromRec.pos, 0x0f8596, 2.8, 0.16);
    }

    const count = isSnap ? 4 : 1;
    for (let k = 0; k < count; k++) {
      const color = isSnap ? 0x1e8a68 : isVote ? 0x0f8596 : (ev.entries > 0 ? 0xd45d2a : 0xd99b66);
      const radius = isSnap ? 0.11 : isVote ? 0.12 : (ev.entries > 0 ? 0.13 : 0.08);
      const mesh = new THREE.Mesh(
        new THREE.SphereGeometry(radius, 12, 12),
        new THREE.MeshStandardMaterial({ color, emissive: color, emissiveIntensity: 1.4, roughness: 0.2 })
      );
      this.scene.add(mesh);

      const p0 = fromRec.pos.clone().add(new THREE.Vector3(0, 1.15, 0));
      const p2 = toRec.pos.clone().add(new THREE.Vector3(0, 1.15, 0));
      const p1 = p0.clone().add(p2).multiplyScalar(0.5);
      p1.y += isSnap ? 2.1 : isVote ? 1.7 : 0.95;

      const blocked = state.cutSet.has(linkKey(ev.from, ev.to));
      const dur = isSnap ? 680 : isVote ? 560 : 460;
      this.particles.push({
        mesh, p0, p1, p2,
        start: performance.now() + k * 75,
        dur: blocked ? dur * 0.55 : dur,
        maxT: blocked ? 0.46 : 1.0,
      });
    }
  }

  getHit(e) {
    const rect = this.renderer.domElement.getBoundingClientRect();
    this.pointer.x = ((e.clientX - rect.left) / rect.width) * 2 - 1;
    this.pointer.y = -((e.clientY - rect.top) / rect.height) * 2 + 1;
    this.raycaster.setFromCamera(this.pointer, this.camera);
    const targets = [];
    for (const rec of this.nodes.values()) targets.push(rec.hit);
    for (const lk of this.links.values()) targets.push(lk.hit, lk.fracture);
    const hits = this.raycaster.intersectObjects(targets, false);
    return hits.length ? hits[0].object.userData : null;
  }

  handleHover(e) {
    const ud = this.getHit(e);
    const tip = $("hover-tip");
    if (!ud) {
      tip.classList.add("hidden");
      this.renderer.domElement.style.cursor = "grab";
      return;
    }
    this.renderer.domElement.style.cursor = "pointer";
    tip.style.left = Math.min(window.innerWidth - 210, e.clientX + 16) + "px";
    tip.style.top = Math.min(window.innerHeight - 95, e.clientY + 14) + "px";
    if (ud.type === "node") {
      const nd = this.nodes.get(ud.id)?.data;
      if (!nd) return;
      tip.innerHTML = '<div class="ht-title">Node ' + nd.id + ' · ' + (nd.alive ? nd.role : 'Offline') + '</div>' +
        '<div class="ht-sub">Term ' + nd.term + ' · Commit ' + nd.commit_index + '</div>' +
        '<div class="ht-hint">Click to focus &amp; inspect</div>';
      tip.classList.remove("hidden");
    } else if (ud.type === "link") {
      const cut = state.cutSet.has(linkKey(ud.a, ud.b));
      tip.innerHTML = '<div class="ht-title">Link ' + ud.a + ' ↔ ' + ud.b + '</div>' +
        '<div class="ht-sub">' + (cut ? 'Partitioned' : 'Connected') + '</div>' +
        '<div class="ht-hint">' + (state.demoFaults ? (cut ? 'Click to heal link' : 'Click to sever link') : 'Demo faults disabled') + '</div>';
      tip.classList.remove("hidden");
    }
  }

  handleClick(e) {
    const ud = this.getHit(e);
    if (!ud) return;
    if (ud.type === "node") {
      state.selectedNode = ud.id;
      this.focusNode(ud.id);
      openDrawer("node");
      renderInspector();
    } else if (ud.type === "link") {
      toggleLink(ud.a, ud.b);
    }
  }

  animate() {
    requestAnimationFrame(() => this.animate());
    const now = performance.now();
    const dt = Math.min(0.05, (now - this.lastFrame) / 1000);
    this.lastFrame = now;

    // Damped spring camera interpolation
    const ease = state.reducedMotion ? 1 : Math.min(1, dt * 6.5);
    this.cam.yaw += (this.cam.targetYaw - this.cam.yaw) * ease;
    this.cam.pitch += (this.cam.targetPitch - this.cam.pitch) * ease;
    this.cam.dist += (this.cam.targetDist - this.cam.dist) * ease;
    this.cam.look.lerp(this.cam.targetLook, ease);
    this.cam.pulse *= Math.pow(0.04, dt);

    const r = this.cam.dist - this.cam.pulse;
    this.camera.position.set(
      this.cam.look.x + r * Math.cos(this.cam.pitch) * Math.sin(this.cam.yaw),
      this.cam.look.y + r * Math.sin(this.cam.pitch),
      this.cam.look.z + r * Math.cos(this.cam.pitch) * Math.cos(this.cam.yaw)
    );
    this.camera.lookAt(this.cam.look);

    // Update node monolith springs
    for (const rec of this.nodes.values()) {
      const k = 42, damp = 9;
      const acc = (rec.targetLift - rec.lift) * k - rec.liftVel * damp;
      rec.liftVel += acc * dt;
      rec.lift += rec.liftVel * dt;
      if (state.reducedMotion) rec.lift = rec.targetLift;
      rec.bodyGroup.position.y = rec.lift;

      if (!state.reducedMotion) {
        rec.core.rotation.y = now * 0.0008;
        if (rec.crown.visible) rec.crown.rotation.z = now * 0.0009;
      }
    }

    // Update physical two-half links (tear apart / re-knit spring)
    const up = new THREE.Vector3(0, 1, 0);
    for (const lk of this.links.values()) {
      if (!lk.pa || !lk.pb) continue;
      lk.tear += (lk.tearTarget - lk.tear) * Math.min(1, dt * 10);
      const dir = new THREE.Vector3().subVectors(lk.pb, lk.pa);
      const fullLen = dir.length();
      const unit = dir.clone().normalize();
      const quat = new THREE.Quaternion().setFromUnitVectors(up, unit);

      const gap = lk.tear * 0.95; // physical tear gap at midpoint
      const segLen = Math.max(0.2, (fullLen - gap) / 2);

      lk.halfA.scale.set(1, segLen, 1);
      lk.halfA.position.copy(lk.pa).addScaledVector(unit, segLen / 2);
      lk.halfA.position.y = 0.14;
      lk.halfA.quaternion.copy(quat);

      lk.halfB.scale.set(1, segLen, 1);
      lk.halfB.position.copy(lk.pb).addScaledVector(unit, -segLen / 2);
      lk.halfB.position.y = 0.14;
      lk.halfB.quaternion.copy(quat);

      lk.hit.scale.set(1, fullLen, 1);
      lk.hit.position.copy(lk.pa).add(lk.pb).multiplyScalar(0.5);
      lk.hit.position.y = 0.18;
      lk.hit.quaternion.copy(quat);

      lk.fracture.position.copy(lk.hit.position);
      lk.fracture.visible = lk.tear > 0.25;
      if (lk.fracture.visible && !state.reducedMotion) lk.fracture.rotation.z = now * 0.002;

      const col = lk.tear > 0.25 ? 0xc83e37 : 0xb5aea2;
      lk.halfA.material.color.setHex(col);
      lk.halfB.material.color.setHex(col);
    }

    // Update eased real-RPC particles
    for (let i = this.particles.length - 1; i >= 0; i--) {
      const pt = this.particles[i];
      if (now < pt.start) { pt.mesh.visible = false; continue; }
      pt.mesh.visible = true;
      const raw = (now - pt.start) / pt.dur;
      if (raw >= 1) {
        this.scene.remove(pt.mesh);
        pt.mesh.geometry.dispose();
        pt.mesh.material.dispose();
        this.particles.splice(i, 1);
        continue;
      }
      // Smooth cubic ease-out
      const eased = 1 - Math.pow(1 - raw, 2.2);
      const t = eased * pt.maxT;
      const u = 1 - t;
      pt.mesh.position.set(
        u * u * pt.p0.x + 2 * u * t * pt.p1.x + t * t * pt.p2.x,
        u * u * pt.p0.y + 2 * u * t * pt.p1.y + t * t * pt.p2.y,
        u * u * pt.p0.z + 2 * u * t * pt.p1.z + t * t * pt.p2.z
      );
    }

    // Update expanding election / commit ripples
    for (let i = this.ripples.length - 1; i >= 0; i--) {
      const rp = this.ripples[i];
      const raw = (now - rp.start) / rp.dur;
      if (raw >= 1) {
        this.scene.remove(rp.mesh);
        rp.mesh.geometry.dispose();
        rp.mesh.material.dispose();
        this.ripples.splice(i, 1);
        continue;
      }
      const eased = 1 - Math.pow(1 - raw, 3);
      const sc = 1 + eased * rp.maxScale;
      rp.mesh.scale.set(sc, sc, 1);
      rp.mesh.material.opacity = (1 - raw) * 0.55;
    }

    this.renderer.render(this.scene, this.camera);
  }

  renderSVG(nodeList) {
    const svg = this.fallbackSvg;
    const n = Math.max(nodeList.length, 1);
    const R = 140;
    const pos = new Map();
    nodeList.forEach((nd, i) => {
      const ang = (i / n) * Math.PI * 2 - Math.PI / 2;
      pos.set(nd.id, { x: Math.cos(ang) * R, y: Math.sin(ang) * R });
    });
    let html = '<circle cx="0" cy="0" r="' + R + '" fill="none" stroke="#d5cfc3" stroke-width="2" />';
    for (let i = 0; i < nodeList.length; i++) {
      for (let j = i + 1; j < nodeList.length; j++) {
        const a = nodeList[i].id, b = nodeList[j].id;
        const pa = pos.get(a), pb = pos.get(b);
        const cut = state.cutSet.has(linkKey(a, b));
        html += '<line x1="' + pa.x + '" y1="' + pa.y + '" x2="' + pb.x + '" y2="' + pb.y +
          '" stroke="' + (cut ? '#c83e37' : '#b7b0a4') + '" stroke-width="' + (cut ? 2.5 : 1.5) +
          '" stroke-dasharray="' + (cut ? '6 5' : '') + '" />';
      }
    }
    nodeList.forEach((nd) => {
      const p = pos.get(nd.id);
      const col = !nd.alive ? '#c83e37' : nd.role === 'Leader' ? '#d45d2a' : '#1a1c1e';
      html += '<g transform="translate(' + p.x + ',' + p.y + ')">' +
        '<circle r="24" fill="#faf8f4" stroke="' + col + '" stroke-width="2.5" />' +
        '<text y="4" text-anchor="middle" fill="' + col + '" font-family="sans-serif" font-size="12" font-weight="600">N' + nd.id + '</text></g>';
    });
    svg.innerHTML = html;
  }
}

const scene = new StudioRaftScene($("scene-host"), $("fallback-svg"));

// =========================================================================
// INTRO / CLUSTER MODE & DRAWER MANAGEMENT
// =========================================================================
function enterClusterMode() {
  state.inIntro = false;
  $("intro-overlay").classList.add("hidden");
  $("btn-skip-intro").classList.add("hidden");
  $("control-dock").classList.remove("hidden");
  $("scene-legend").classList.remove("hidden");
  if (location.hash !== "#cluster") history.replaceState(null, "", "#cluster");
  scene.resetCamera();
}

function enterIntroMode() {
  state.inIntro = true;
  closeDrawer();
  $("intro-overlay").classList.remove("hidden");
  $("intro-overlay").scrollTop = 0;
  $("btn-skip-intro").classList.remove("hidden");
  $("control-dock").classList.add("hidden");
  $("scene-legend").classList.add("hidden");
  history.replaceState(null, "", "#intro");
  scene.setIntroCamera(0);
}

function openDrawer(tab) {
  state.activeTab = tab;
  $("side-drawer").classList.remove("closed");
  const titles = { node: "Node Inspector", links: "Network Links", data: "Key-Value Store", log: "Replicated Log", events: "Live Raft Events" };
  $("drawer-title").textContent = titles[tab] || tab;
  document.querySelectorAll(".tab-pane").forEach((p) => p.classList.toggle("hidden", p.dataset.pane !== tab));
  document.querySelectorAll(".dock-tab").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
}

function closeDrawer() {
  state.activeTab = null;
  $("side-drawer").classList.add("closed");
  document.querySelectorAll(".dock-tab").forEach((b) => b.classList.remove("active"));
}

// =========================================================================
// UI RENDERING
// =========================================================================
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
      scene.focusNode(state.selectedNode);
      renderInspector();
    };
  });
  const nd = nodes.find((x) => x.id === state.selectedNode) || nodes[0];
  if (!nd) return;
  $("ins-id").textContent = "Node " + nd.id + (nd.alive ? " · Online" : " · Killed");
  $("ins-role").textContent = nd.alive ? nd.role : "Offline";
  $("ins-term").textContent = String(nd.term);
  $("ins-idx").textContent = nd.commit_index + " / " + nd.last_index;
}

function renderLinkMatrix() {
  const nodes = state.cluster?.nodes || [];
  const pairs = [];
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) pairs.push([nodes[i].id, nodes[j].id]);
  }
  const wrap = $("link-matrix");
  wrap.innerHTML = pairs.map(([a, b]) => {
    const cut = state.cutSet.has(linkKey(a, b));
    return '<button class="lcell ' + (cut ? 'cut' : '') + '" data-a="' + a + '" data-b="' + b + '" ' +
      (state.demoFaults ? '' : 'disabled') + '><span>' + a + ' ↔ ' + b + '</span><span class="lstate">' + (cut ? 'Cut' : 'Linked') + '</span></button>';
  }).join("");
  wrap.querySelectorAll(".lcell").forEach((btn) => {
    btn.onclick = () => toggleLink(Number(btn.dataset.a), Number(btn.dataset.b));
  });
}

function renderKVList() {
  const keys = state.cluster?.keys || [];
  $("kv-count").textContent = keys.length + " keys";
  $("kv-list").innerHTML = keys.length === 0
    ? '<p class="section-note">No keys written yet.</p>'
    : keys.map((k) =>
        '<div class="kv-item"><div><span class="kv-k">' + escapeHtml(k.key) + '</span><span class="kv-v">' + escapeHtml(k.value) + '</span></div>' +
        '<button class="kv-del" data-k="' + escapeHtml(k.key) + '" title="Delete">×</button></div>'
      ).join("");
  $("kv-list").querySelectorAll(".kv-del").forEach((btn) => {
    btn.onclick = () => apiPost("/api/control/delete", { key: btn.dataset.k }, "Deleted " + btn.dataset.k);
  });
}

function renderLogs() {
  const nodes = state.cluster?.nodes || [];
  $("log-rows").innerHTML = nodes.map((nd) => {
    const cls = !nd.alive ? "dead" : nd.role === "Leader" ? "leader" : "";
    const entries = (nd.log_entries || []).slice(-14);
    const tape = entries.length === 0
      ? '<span class="section-note">No entries</span>'
      : entries.map((e) =>
          '<div class="lentry ' + (e.committed ? 'committed' : 'uncommitted') + '">#' + e.index + ' · T' + e.term + ' ' + escapeHtml(e.summary) + '</div>'
        ).join("");
    return '<div class="log-node-block"><div class="log-node-head ' + cls + '"><span>Node ' + nd.id + ' · ' + (nd.alive ? nd.role : 'Offline') + '</span><span class="mono muted">commit ' + nd.commit_index + '</span></div><div class="log-tape">' + tape + '</div></div>';
  }).join("");
}

function renderTimeline() {
  const filtered = state.events.filter((ev) => {
    if (state.filter === "all") return true;
    if (state.filter === "append") return ev.kind === "append_entries";
    if (state.filter === "vote") return ev.kind === "request_vote" || ev.kind === "pre_vote";
    if (state.filter === "snap") return ev.kind === "install_snapshot";
    if (state.filter === "fault") return ev.kind === "fault" || ev.kind === "role_change";
    return true;
  }).slice(-50).reverse();

  $("timeline-list").innerHTML = filtered.map((ev) => {
    const d = new Date(ev.time_ms || Date.now());
    const ts = d.toTimeString().slice(0, 8) + "." + String(d.getMilliseconds()).padStart(3, "0");
    const cls = ev.kind === "append_entries" ? "append"
      : (ev.kind === "request_vote" || ev.kind === "pre_vote") ? "vote"
      : ev.kind === "install_snapshot" ? "snap" : "fault";
    const desc = ev.detail || (ev.from && ev.to
      ? "Node " + ev.from + " → Node " + ev.to + " (term " + ev.term + (ev.entries ? ", " + ev.entries + " entries" : "") + ")"
      : "Node " + ev.from + " became " + (ev.role || "") + " (term " + ev.term + ")");
    return '<div class="ev-line"><div class="ev-top"><span class="ev-kind ' + cls + '">' + ev.kind.replace(/_/g, " ") + '</span><span class="muted">' + ts + '</span></div><div>' + escapeHtml(desc) + '</div></div>';
  }).join("");
}

function applyClusterSnapshot(snap) {
  state.cluster = snap;
  state.demoFaults = !!snap.demo_faults;
  state.cutSet = new Set((snap.cut_links || []).map((l) => linkKey(l.a, l.b)));

  const badge = $("fault-badge");
  badge.textContent = state.demoFaults ? "Interactive Demo" : "Read-only";
  badge.classList.toggle("armed", state.demoFaults);
  document.querySelectorAll(".fault-only").forEach((el) => { el.disabled = !state.demoFaults; });

  const nodes = snap.nodes || [];
  let maxTerm = 0, maxCommit = 0, leaderId = 0;
  for (const nd of nodes) {
    if (nd.term > maxTerm) maxTerm = nd.term;
    if (nd.commit_index > maxCommit) maxCommit = nd.commit_index;
    if (nd.alive && nd.role === "Leader") leaderId = nd.id;
  }

  // Trigger real-event motion accents on commit wave or new leader election
  if (state.lastCommit > 0 && maxCommit > state.lastCommit) {
    scene.spawnRipple(new THREE.Vector3(0, 0, 0), 0x1e8a68, 5.4, 0.09);
  }
  if (state.lastLeader > 0 && leaderId > 0 && leaderId !== state.lastLeader) {
    scene.pulseCamera();
    const lRec = scene.nodes.get(leaderId);
    if (lRec) scene.spawnRipple(lRec.pos, 0xd45d2a, 3.8, 0.14);
  }
  state.lastTerm = maxTerm;
  state.lastCommit = maxCommit;
  state.lastLeader = leaderId;

  $("m-term").textContent = String(maxTerm);
  $("m-leader").textContent = leaderId ? "N" + leaderId : "Electing";
  $("m-commit").textContent = String(maxCommit);
  $("m-tput").textContent = (snap.throughput_ops_sec || 0).toFixed(1) + "/s";

  scene.syncCluster(snap);
  renderInspector();
  renderLinkMatrix();
  renderKVList();
  renderLogs();
}

// =========================================================================
// API & SSE
// =========================================================================
async function apiPost(url, body, okMsg) {
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) { showToast(data.error || res.statusText); return; }
    if (okMsg) showToast(okMsg);
    await pollCluster();
  } catch (e) {
    showToast(e.message);
  }
}

function toggleLink(a, b) {
  if (!state.demoFaults) { showToast("Demo faults disabled (launch via qkvdemo or --demo-faults)"); return; }
  const cut = !state.cutSet.has(linkKey(a, b));
  apiPost("/api/control/partition", { a, b, cut }, (cut ? "Severed link " : "Re-knitted link ") + a + " ↔ " + b);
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
      if (ev.kind === "role_change" && ev.role === "Leader") scene.pulseCamera();
      if (state.activeTab === "events") renderTimeline();
    } catch (_) {}
  };
}

// =========================================================================
// WIRE EVENTS & KEYBOARD SHORTCUTS
// =========================================================================
$("intro-overlay").addEventListener("scroll", () => {
  const el = $("intro-overlay");
  const maxScroll = Math.max(1, el.scrollHeight - el.clientHeight);
  const progress = el.scrollTop / maxScroll;
  state.introProgress = progress;
  scene.setIntroCamera(progress);
});

$("btn-start-scroll").onclick = () => $("intro-overlay").scrollBy({ top: window.innerHeight * 0.9, behavior: "smooth" });
$("btn-skip-intro").onclick = enterClusterMode;
$("btn-enter-now").onclick = enterClusterMode;
$("btn-enter-cluster").onclick = enterClusterMode;
$("btn-tour").onclick = enterIntroMode;

document.querySelectorAll(".dock-tab").forEach((btn) => {
  btn.onclick = () => {
    const tab = btn.dataset.tab;
    if (state.activeTab === tab) closeDrawer();
    else {
      openDrawer(tab);
      if (tab === "events") renderTimeline();
    }
  };
});
$("btn-close-drawer").onclick = closeDrawer;

$("btn-kill").onclick = () => apiPost("/api/control/kill", { node_id: state.selectedNode }, "Killed Node " + state.selectedNode);
$("btn-restart").onclick = () => apiPost("/api/control/restart", { node_id: state.selectedNode }, "Restarted Node " + state.selectedNode);
$("btn-transfer").onclick = () => apiPost("/api/control/transfer-leader", { target_id: state.selectedNode }, "Transferred leadership to Node " + state.selectedNode);
$("btn-heal-all").onclick = () => apiPost("/api/control/heal-all", {}, "All links healed");
$("btn-drawer-heal").onclick = () => apiPost("/api/control/heal-all", {}, "All links healed");
$("btn-maj-split").onclick = () => apiPost("/api/control/majority-split", {}, "Partitioned [1,2,3] | [4,5]");
$("btn-drawer-split").onclick = () => apiPost("/api/control/majority-split", {}, "Partitioned [1,2,3] | [4,5]");
$("btn-isolate-leader").onclick = () => apiPost("/api/control/isolate-leader", {}, "Isolated current leader");
$("btn-add-6").onclick = () => apiPost("/api/control/add-member", { node_id: 6 }, "Joining Node 6 as learner");
$("btn-rem-6").onclick = () => apiPost("/api/control/remove-member", { node_id: 6 }, "Removing Node 6");
$("btn-reset-cam").onclick = () => scene.resetCamera();
$("btn-shortcuts").onclick = () => $("shortcuts-modal").classList.remove("hidden");
$("btn-close-modal").onclick = () => $("shortcuts-modal").classList.add("hidden");
$("shortcuts-modal").onclick = (e) => { if (e.target === $("shortcuts-modal")) $("shortcuts-modal").classList.add("hidden"); };

const rmBtn = $("btn-reduced-motion");
const syncRM = () => { rmBtn.textContent = state.reducedMotion ? "Reduced" : "Motion"; };
syncRM();
rmBtn.onclick = () => { state.reducedMotion = !state.reducedMotion; syncRM(); };

$("kv-form").onsubmit = async (e) => {
  e.preventDefault();
  const key = $("kv-key").value.trim();
  const value = $("kv-val").value.trim();
  if (!key) return;
  await apiPost("/api/control/put", { key, value }, "Committed " + key + " = " + value);
  $("kv-key").value = "";
  $("kv-val").value = "";
};

$("filter-bar").querySelectorAll(".fpill").forEach((btn) => {
  btn.onclick = () => {
    state.filter = btn.dataset.filter;
    $("filter-bar").querySelectorAll(".fpill").forEach((b) => b.classList.toggle("active", b === btn));
    renderTimeline();
  };
});

window.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA") return;
  if (e.key >= "1" && e.key <= "5") {
    if (state.inIntro) enterClusterMode();
    state.selectedNode = Number(e.key);
    scene.focusNode(state.selectedNode);
    renderInspector();
  } else if (e.key === "r" || e.key === "R") {
    scene.resetCamera();
  } else if (e.key === "d" || e.key === "D") {
    if (state.inIntro) enterClusterMode();
    if (state.activeTab) closeDrawer(); else openDrawer("node");
  } else if (e.key === "h" || e.key === "H") {
    if (state.demoFaults) apiPost("/api/control/heal-all", {}, "All links healed");
  } else if (e.key === "m" || e.key === "M") {
    state.reducedMotion = !state.reducedMotion; syncRM();
  } else if (e.key === "?") {
    $("shortcuts-modal").classList.toggle("hidden");
  } else if (e.key === "Escape") {
    $("shortcuts-modal").classList.add("hidden");
    closeDrawer();
    scene.resetCamera();
  }
});

// Initialize mode
if (state.inIntro) {
  enterIntroMode();
} else {
  enterClusterMode();
}

pollCluster();
setInterval(pollCluster, 700);
connectSSE();
