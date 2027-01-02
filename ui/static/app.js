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
  staleLeaders: new Set(),
  leaderView: null,
};

// ---------------------------------------------------------------------------
// Leader classification.
//
// During a partition a minority-side node can still *believe* it is leader at an
// older term while the majority has elected a new leader. Such a node cannot
// commit anything. We compute, from the real cut links and alive flags, which
// nodes each node can still exchange messages with, and call a leader "stale"
// when its reachable voters are fewer than a majority. The cluster leader shown
// in the status pill is the highest-term leader that still has a quorum.
// ---------------------------------------------------------------------------
function reachableFrom(id, nodes, cutSet) {
  const alive = new Set(nodes.filter((n) => n.alive).map((n) => n.id));
  const seen = new Set();
  if (!alive.has(id)) return seen;
  seen.add(id);
  const queue = [id];
  while (queue.length) {
    const cur = queue.shift();
    for (const other of alive) {
      if (seen.has(other)) continue;
      if (cutSet.has(linkKey(cur, other))) continue;
      seen.add(other);
      queue.push(other);
    }
  }
  return seen;
}

function leaderHasQuorum(nd, nodes, cutSet) {
  const voters = nd.voters && nd.voters.length ? nd.voters : nodes.map((n) => n.id);
  const reach = reachableFrom(nd.id, nodes, cutSet);
  let count = 0;
  for (const v of voters) if (reach.has(v)) count++;
  return count * 2 > voters.length;
}

function classifyLeaders(nodes, cutSet) {
  // Single-node observability mode (--ui-addr): only the local node is visible,
  // so we cannot inspect peer liveness or links — trust this node's own Raft view.
  if (nodes.length === 1) {
    const nd = nodes[0];
    if (nd && nd.alive && nd.role === "Leader") {
      return { active: nd, stale: new Set(), leaders: [nd] };
    }
    return { active: null, stale: new Set(), leaders: [] };
  }
  const leaders = nodes.filter((n) => n.alive && n.role === "Leader");
  const withQuorum = leaders
    .filter((n) => leaderHasQuorum(n, nodes, cutSet))
    .sort((a, b) => b.term - a.term || a.id - b.id);
  const active = withQuorum[0] || null;
  const stale = new Set(leaders.filter((n) => !active || n.id !== active.id).map((n) => n.id));
  return { active, stale, leaders };
}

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
      pitch: 0.33, targetPitch: 0.33,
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

  makeBackdropTexture() {
    const c = document.createElement("canvas");
    c.width = 16; c.height = 512;
    const ctx = c.getContext("2d");
    const g = ctx.createLinearGradient(0, 0, 0, 512);
    g.addColorStop(0, "#a9937e");
    g.addColorStop(0.42, "#c9b6a1");
    g.addColorStop(0.7, "#dccdb9");
    g.addColorStop(1, "#c3b09b");
    ctx.fillStyle = g;
    ctx.fillRect(0, 0, 16, 512);
    const tex = new THREE.CanvasTexture(c);
    tex.colorSpace = THREE.SRGBColorSpace;
    return tex;
  }

  makeFloorTexture() {
    const c = document.createElement("canvas");
    c.width = 1024; c.height = 1024;
    const ctx = c.getContext("2d");
    const g = ctx.createRadialGradient(512, 500, 60, 512, 512, 520);
    g.addColorStop(0, "#e9dfd1");
    g.addColorStop(0.28, "#dccfbe");
    g.addColorStop(0.62, "#c8b7a3");
    g.addColorStop(1, "#ad9b87");
    ctx.fillStyle = g;
    ctx.fillRect(0, 0, 1024, 1024);
    const tex = new THREE.CanvasTexture(c);
    tex.colorSpace = THREE.SRGBColorSpace;
    tex.anisotropy = 4;
    return tex;
  }

  buildStudioEnv() {
    const pmrem = new THREE.PMREMGenerator(this.renderer);
    const envScene = new THREE.Scene();
    envScene.background = new THREE.Color(0x8c7d6e);
    const topPanel = new THREE.Mesh(
      new THREE.PlaneGeometry(24, 24),
      new THREE.MeshBasicMaterial({ color: 0xfff6ea, side: THREE.DoubleSide })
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

  makeGlowSprite() {
    const c = document.createElement("canvas");
    c.width = 128; c.height = 128;
    const ctx = c.getContext("2d");
    const g = ctx.createRadialGradient(64, 64, 6, 64, 64, 60);
    g.addColorStop(0, "rgba(255, 255, 255, 0.95)");
    g.addColorStop(0.35, "rgba(255, 255, 255, 0.38)");
    g.addColorStop(1, "rgba(255, 255, 255, 0)");
    ctx.fillStyle = g;
    ctx.fillRect(0, 0, 128, 128);
    const tex = new THREE.CanvasTexture(c);
    return new THREE.Sprite(new THREE.SpriteMaterial({ map: tex, transparent: true, depthWrite: false, blending: THREE.AdditiveBlending, opacity: 0.8 }));
  }

  initWebGL() {
    this.scene = new THREE.Scene();
    this.scene.background = this.makeBackdropTexture();
    this.scene.fog = new THREE.FogExp2(0xd8c9b6, 0.021);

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

    // Studio 3-point lighting: low ambient fill + strong directional key (upper left) + cool rim
    this.scene.add(new THREE.HemisphereLight(0xfff1e0, 0x6e5f50, 0.55));

    const key = new THREE.DirectionalLight(0xfff2e2, 3.1);
    key.position.set(-7.5, 11, 6.5);
    key.castShadow = true;
    key.shadow.mapSize.set(2048, 2048);
    key.shadow.camera.near = 2;
    key.shadow.camera.far = 36;
    const d = 9.5;
    key.shadow.camera.left = -d; key.shadow.camera.right = d;
    key.shadow.camera.top = d; key.shadow.camera.bottom = -d;
    key.shadow.bias = -0.0005;
    key.shadow.radius = 3;
    key.shadow.intensity = 1;
    this.scene.add(key);

    const rim = new THREE.DirectionalLight(0xcfe0ee, 1.1);
    rim.position.set(-10, 7, -8);
    this.scene.add(rim);

    this.leaderLight = new THREE.PointLight(0xe57a3c, 0, 10, 1.6);
    this.leaderLight.position.set(0, 3.2, 0);
    this.scene.add(this.leaderLight);

    // Warm gradient floor catching deeper contact shadows
    const floor = new THREE.Mesh(
      new THREE.PlaneGeometry(120, 120),
      new THREE.MeshStandardMaterial({ map: this.makeFloorTexture(), roughness: 0.86, metalness: 0.0 })
    );
    floor.rotation.x = -Math.PI / 2;
    floor.position.y = -0.04;
    floor.receiveShadow = true;
    this.scene.add(floor);

    // Refined matte ceramic pedestal ring with brushed titanium inlays
    const plinthSide = new THREE.MeshStandardMaterial({ color: 0x77614e, roughness: 0.42, metalness: 0.32 });
    const plinthTop = new THREE.MeshStandardMaterial({ color: 0xe2d5c3, roughness: 0.7, metalness: 0.02 });
    const plinth = new THREE.Mesh(
      new THREE.CylinderGeometry(5.05, 5.18, 0.18, 96),
      [plinthSide, plinthTop, plinthSide]
    );
    plinth.position.y = -0.03;
    plinth.castShadow = true;
    plinth.receiveShadow = true;
    this.scene.add(plinth);

    const track = new THREE.Mesh(
      new THREE.RingGeometry(3.85, 4.35, 72),
      new THREE.MeshStandardMaterial({ color: 0xc9b9a4, roughness: 0.5, metalness: 0.18, side: THREE.DoubleSide })
    );
    track.rotation.x = -Math.PI / 2;
    track.position.y = 0.065;
    track.receiveShadow = true;
    this.scene.add(track);

    const inlay = new THREE.Mesh(
      new THREE.TorusGeometry(4.1, 0.016, 12, 96),
      new THREE.MeshStandardMaterial({ color: 0x8d8175, metalness: 0.9, roughness: 0.28 })
    );
    inlay.rotation.x = Math.PI / 2;
    inlay.position.y = 0.072;
    this.scene.add(inlay);

    const centerDisc = new THREE.Mesh(
      new THREE.CylinderGeometry(0.85, 0.92, 0.06, 48),
      new THREE.MeshStandardMaterial({ color: 0xcdbfac, roughness: 0.6, metalness: 0.1 })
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
    if (aspect < 1.0) return base * Math.min(2.42, 1.0 / Math.max(0.46, aspect) * 1.12);
    return base;
  }

  setIntroCamera(progress) {
    const p = Math.max(0, Math.min(1, progress));
    if (p < 0.33) {
      const t = p / 0.33;
      this.cam.targetYaw = 0.58 + t * 0.42;
      this.cam.targetPitch = 0.42 + t * 0.08;
      this.cam.targetDist = this.responsiveDist(16.0 - t * 2.2);
      this.cam.targetLook.set(-2.05, 0.55, 0.3);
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
    const narrow = (this.host.clientWidth || window.innerWidth) < (this.host.clientHeight || window.innerHeight);
    this.cam.targetYaw = 0.55;
    this.cam.targetPitch = narrow ? 0.46 : 0.33;
    this.cam.targetDist = this.responsiveDist(narrow ? 13.9 : 13.4);
    this.cam.targetLook.set(0, 0.42, 0);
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
      new THREE.RingGeometry(0.505, 0.52, 96),
      new THREE.MeshBasicMaterial({ color: colorHex, transparent: true, opacity: 0.5, side: THREE.DoubleSide, depthWrite: false })
    );
    mesh.rotation.x = -Math.PI / 2;
    mesh.position.set(pos.x, y, pos.z);
    this.scene.add(mesh);
    this.ripples.push({ mesh, start: performance.now(), dur: 1100, maxScale: maxRadius / 0.5 });
  }

  makeMonolith(id) {
    const root = new THREE.Group();

    // Recessed floor socket (stays fixed on the ceramic pedestal)
    const socket = new THREE.Mesh(
      new THREE.CylinderGeometry(0.8, 0.86, 0.07, 48),
      new THREE.MeshStandardMaterial({ color: 0xb3a390, metalness: 0.45, roughness: 0.42 })
    );
    socket.position.y = 0.075;
    socket.receiveShadow = true;
    root.add(socket);

    // Moving assembly (springs up for the Leader, sinks into the socket when killed)
    const bodyGroup = new THREE.Group();
    root.add(bodyGroup);

    const polishedDark = new THREE.MeshPhysicalMaterial({
      color: 0x1d1a18, metalness: 0.55, roughness: 0.22, clearcoat: 1.0, clearcoatRoughness: 0.12,
    });
    const brushedRing = new THREE.MeshStandardMaterial({ color: 0xb9aa97, metalness: 0.95, roughness: 0.3 });

    // Polished dark plinth with a slim brushed collar
    const base = new THREE.Mesh(new THREE.CylinderGeometry(0.62, 0.7, 0.26, 64), polishedDark);
    base.position.y = 0.22;
    base.castShadow = true;
    base.receiveShadow = true;
    base.userData = { type: "node", id };
    bodyGroup.add(base);

    const rimShell = new THREE.Mesh(
      new THREE.CylinderGeometry(0.505, 0.525, 1.5, 64, 1, true),
      new THREE.MeshPhysicalMaterial({ color: 0xffffff, roughness: 0.02, metalness: 0, transparent: true, opacity: 0.38, side: THREE.BackSide, depthWrite: false, clearcoat: 1 })
    );
    rimShell.position.y = 1.1;
    bodyGroup.add(rimShell);

    const collar = new THREE.Mesh(new THREE.TorusGeometry(0.6, 0.022, 12, 72), brushedRing);
    collar.rotation.x = Math.PI / 2;
    collar.position.y = 0.35;
    bodyGroup.add(collar);

    // Substantial crystal volume: the body of the node
    const glassMat = new THREE.MeshPhysicalMaterial({
      color: 0xf8f6f2,
      roughness: 0.03,
      metalness: 0.0,
      transmission: 0,
      thickness: 0.2,
      ior: 1.5,
      transparent: true,
      opacity: 0.40,
      depthWrite: false,
      clearcoat: 1.0,
      clearcoatRoughness: 0.05,
      envMapIntensity: 1.3,
      attenuationColor: new THREE.Color(0xffffff),
      attenuationDistance: 6,
    });
    const profile = [
      [0.49, -0.75], [0.54, -0.71], [0.56, -0.62], [0.56, 0.62],
      [0.54, 0.71], [0.49, 0.75]
    ].map((p) => new THREE.Vector2(p[0], p[1]));
    glassMat.side = THREE.FrontSide;
    glassMat.onBeforeCompile = (shader) => {
      shader.vertexShader = "varying vec3 vShellN;\nvarying vec3 vShellV;\n" + shader.vertexShader;
      shader.vertexShader = shader.vertexShader.replace("#include <begin_vertex>", "#include <begin_vertex>" + "\n" +
        "vShellN = normalize(normalMatrix * normal);" + "\n" +
        "vShellV = -(modelViewMatrix * vec4(position, 1.0)).xyz;");
      shader.fragmentShader = "varying vec3 vShellN;\nvarying vec3 vShellV;\n" + shader.fragmentShader;
      shader.fragmentShader = shader.fragmentShader.replace("#include <opaque_fragment>", [
        "vec3 sn = normalize(vShellN);",
        "float fres = pow(1.0 - abs(dot(sn, normalize(vShellV))), 1.7);",
        "float strip = exp(-pow((sn.x + 0.66) * 8.5, 2.0)) * step(0.0, sn.z);",
        "float strip2 = exp(-pow((sn.x - 0.82) * 13.0, 2.0)) * step(0.0, sn.z);",
        "vec3 edgeCol = diffuseColor.rgb * vec3(0.46, 0.40, 0.34);",
        "outgoingLight = mix(outgoingLight, edgeCol, fres * 0.72);",
        "outgoingLight = mix(outgoingLight, vec3(1.0, 0.98, 0.93), clamp(strip * 0.85 + strip2 * 0.55, 0.0, 1.0));",
        "diffuseColor.a = clamp(diffuseColor.a * 0.42 + fres * 0.58 + strip * 0.48 + strip2 * 0.30, 0.0, 0.92);",
        "#include <opaque_fragment>"
      ].join("\n"));
    };
    const glass = new THREE.Mesh(new THREE.LatheGeometry(profile, 64), glassMat);
    glass.position.y = 1.1;
    glass.userData = { type: "node", id };
    bodyGroup.add(glass);

    // Slim top cap
    const capGlass = new THREE.MeshPhysicalMaterial({ color: 0xf7f3ee, roughness: 0.08, metalness: 0, transmission: 0.86, thickness: 0.2, ior: 1.45, transparent: true, clearcoat: 1 });
    const cap = new THREE.Mesh(new THREE.CylinderGeometry(0.46, 0.48, 0.045, 64), capGlass);
    cap.position.y = 1.88;
    const capLip = new THREE.Mesh(new THREE.TorusGeometry(0.5, 0.028, 12, 72), polishedDark);
    capLip.rotation.x = Math.PI / 2;
    capLip.position.y = 1.9;
    capLip.castShadow = true;
    bodyGroup.add(capLip);
    cap.castShadow = true;
    cap.userData = { type: "node", id };
    bodyGroup.add(cap);
    const capRing = new THREE.Mesh(new THREE.TorusGeometry(0.5, 0.016, 10, 72), brushedRing);
    capRing.rotation.x = Math.PI / 2;
    capRing.position.y = 1.85;
    bodyGroup.add(capRing);

    // Luminous inner core: the focal point; its colour and intensity encode role & health
    const coreMat = new THREE.MeshBasicMaterial({
      color: 0x2f78b8,
      toneMapped: false,
    });
    coreMat.onBeforeCompile = (shader) => {
      const decl = "varying vec3 vShellN;\nvarying vec3 vShellV;\n";
      shader.vertexShader = decl + shader.vertexShader;
      shader.vertexShader = shader.vertexShader.replace("#include <begin_vertex>", "#include <begin_vertex>" + "\n" +
        "vShellN = normalize(normalMatrix * normal);" + "\n" +
        "vShellV = -(modelViewMatrix * vec4(position, 1.0)).xyz;");
      shader.fragmentShader = decl + shader.fragmentShader;
      shader.fragmentShader = shader.fragmentShader.replace("#include <opaque_fragment>", [
        "float coreFacing = abs(dot(normalize(vShellN), normalize(vShellV)));",
        "float coreInner = pow(coreFacing, 3.0);",
        "outgoingLight = mix(outgoingLight * 0.73, outgoingLight, smoothstep(0.0, 0.65, coreFacing));",
        "outgoingLight += (vec3(1.0) - outgoingLight) * coreInner * 0.28 * min(1.0, length(outgoingLight) * 1.5);",
        "#include <opaque_fragment>"
      ].join("\n"));
    };
    const core = new THREE.Mesh(new THREE.CapsuleGeometry(0.27, 0.92, 12, 32), coreMat);
    core.position.y = 1.1;
    core.userData = { type: "node", id };
    bodyGroup.add(core);

    // Soft halo around the core only (tasteful bloom substitute, no post-processing pass)
    const glow = this.makeGlowSprite();
    glow.position.y = 1.1;
    glow.scale.set(2.2, 2.6, 1);
    bodyGroup.add(glow);

    // Thin halo ring above the cap: solid brass for the quorum leader, hollow/dim for a stale leader
    const crown = new THREE.Mesh(
      new THREE.TorusGeometry(0.66, 0.02, 12, 64),
      new THREE.MeshStandardMaterial({ color: 0xe08a3c, metalness: 0.7, roughness: 0.25, emissive: 0xe07a2a, emissiveIntensity: 0.9 })
    );
    crown.rotation.x = Math.PI / 2;
    crown.position.y = 2.08;
    crown.visible = false;
    bodyGroup.add(crown);

    const staleRing = new THREE.Mesh(
      new THREE.TorusGeometry(0.66, 0.012, 8, 64),
      new THREE.MeshStandardMaterial({ color: 0x8a7d70, metalness: 0.4, roughness: 0.6, transparent: true, opacity: 0.7 })
    );
    staleRing.rotation.x = Math.PI / 2;
    staleRing.position.y = 2.08;
    staleRing.visible = false;
    bodyGroup.add(staleRing);

    // Candidate ring (teal), pulses with the candidate state
    const candRing = new THREE.Mesh(
      new THREE.TorusGeometry(0.78, 0.018, 10, 64),
      new THREE.MeshBasicMaterial({ color: 0x19a7b8, transparent: true, opacity: 0.85 })
    );
    candRing.rotation.x = Math.PI / 2;
    candRing.position.y = 0.12;
    candRing.visible = false;
    root.add(candRing);

    const hit = new THREE.Mesh(
      new THREE.CylinderGeometry(0.78, 0.78, 2.2, 12),
      new THREE.MeshBasicMaterial({ visible: false })
    );
    hit.position.y = 1.1;
    hit.userData = { type: "node", id };
    bodyGroup.add(hit);

    return {
      root, bodyGroup, core, coreMat, glow, crown, staleRing, candRing, glassMat, hit,
      lift: 0, liftVel: 0, targetLift: 0, pos: new THREE.Vector3(), kind: "follower", label: null,
    };
  }

  updateNodeLabel(rec, nd, isStale) {
    const layer = $("node-labels");
    if (!layer) return;
    if (!rec.label) {
      rec.label = document.createElement("div");
      rec.label.className = "node-chip";
      layer.appendChild(rec.label);
    }
    const kind = rec.kind;
    const narrow = (this.host.clientWidth || window.innerWidth) < 560;
    const roleText = !nd.alive ? "Offline"
      : isStale ? (narrow ? "stale · t" + nd.term : "stale leader · term " + nd.term + " (no quorum)")
      : nd.role === "PreCandidate" ? (narrow ? "Pre-vote · t" + nd.term : "Pre-vote · term " + nd.term)
      : narrow ? nd.role + " · t" + nd.term : nd.role + " · term " + nd.term;
    const key = kind + roleText + (narrow ? "|n" : "");
    if (rec.label.dataset.key !== key) {
      rec.label.dataset.key = key;
      rec.label.className = "node-chip " + kind;
      rec.label.innerHTML = '<i></i><b>N' + nd.id + '</b><span>' + escapeHtml(roleText) + '</span>';
    }
  }

  updateLabels() {
    const w = this.host.clientWidth || window.innerWidth;
    const h = this.host.clientHeight || window.innerHeight;
    const v = new THREE.Vector3();
    const proj = (x, y, z) => {
      v.set(x, y, z).project(this.camera);
      return { x: (v.x * 0.5 + 0.5) * w, y: (-v.y * 0.5 + 0.5) * h, z: v.z };
    };
    const boxes = [];
    for (const rec of this.nodes.values()) {
      const lift = rec.bodyGroup.position.y;
      const hasRing = rec.crown.visible || rec.staleRing.visible;
      const top = proj(rec.pos.x, lift + (hasRing ? 2.40 : 2.08), rec.pos.z);
      const bot = proj(rec.pos.x, Math.min(lift, 0) + 0.02, rec.pos.z);
      const ctr = proj(rec.pos.x, lift + 0.3, rec.pos.z);
      const right = new THREE.Vector3().setFromMatrixColumn(this.camera.matrixWorld, 0);
      const edge = proj(rec.pos.x + right.x * 0.82, lift + 0.3 + right.y * 0.82, rec.pos.z + right.z * 0.82);
      const halfW = Math.max(12, Math.abs(edge.x - ctr.x));
      boxes.push({ id: rec.data ? rec.data.id : 0, l: ctr.x - halfW, r: ctr.x + halfW, t: top.y - 4, b: bot.y + 12 });
    }
    const placed = [];
    const hud = [];
    for (const el of document.querySelectorAll(".status-pill, .pill-btn, .mode-chip, .scene-legend, .control-dock, .mobile-summary, .side-drawer:not(.closed)")) {
      const r = el.getBoundingClientRect();
      if (r.width > 0 && r.height > 0) hud.push({ l: r.left - 4, r: r.right + 4, t: r.top - 4, b: r.bottom + 4 });
    }
    const items = [];
    for (const rec of this.nodes.values()) {
      if (!rec.label) continue;
      const lift = rec.bodyGroup.position.y;
      const topY = lift + (rec.crown.visible || rec.staleRing.visible ? 2.46 : 2.12);
      const p = proj(rec.pos.x, topY, rec.pos.z);
      const bot = proj(rec.pos.x, Math.min(lift, 0) + 0.02, rec.pos.z);
      if (p.z > 1) { rec.label.style.display = 'none'; continue; }
      rec.label.style.display = '';
      const ownBox = boxes.find((b) => rec.data && b.id === rec.data.id);
      const anchorY = ownBox ? ownBox.t - 2 : p.y;
      const bottomY = ownBox ? ownBox.b : bot.y;
      items.push({ rec, x: p.x, y: anchorY, by: bottomY, w: rec.label.offsetWidth || 90, h: rec.label.offsetHeight || 24 });
    }
    items.sort((a, b) => b.y - a.y);
    const overlapArea = (rc, o) => {
      const ix = Math.min(rc.r, o.r) - Math.max(rc.l, o.l);
      const iy = Math.min(rc.b, o.b) - Math.max(rc.t, o.t);
      return ix > 0 && iy > 0 ? ix * iy : 0;
    };
    for (const it of items) {
      const lw = it.w, lh = it.h;
      const rectAt = (cx, by) => ({ l: cx - lw / 2, r: cx + lw / 2, t: by - lh, b: by });
      const own = it.rec.data ? it.rec.data.id : -1;
      const others = boxes;
      const cands = [];
      const push = (cx, by, cost) => cands.push({ cx, by, cost });
      push(it.x, it.y - 5, 0);
      for (let s = 1; s <= 4; s++) {
        push(it.x, it.y - 5 - s * (lh + 3), 10 + s * 26);
        push(it.x - s * 16, it.y - 5, 4 + s * 5);
        push(it.x + s * 16, it.y - 5, 4 + s * 5);
      }
      const midY = (it.y + it.by) / 2;
      const ownBox = boxes.find((b) => b.id === own);
      const ownHalf = ownBox ? (ownBox.r - ownBox.l) / 2 : 18;
      push(it.x - lw / 2 - ownHalf - 8, midY + lh / 2, 22);
      push(it.x + lw / 2 + ownHalf + 8, midY + lh / 2, 22);
      push(it.x - lw * 0.72 - 10, it.y - 5, 12);
      push(it.x + lw * 0.72 + 10, it.y - 5, 12);
      push(it.x, it.by + lh + 8, 34);
      push(it.x - lw * 0.55, it.by + lh + 6, 38);
      push(it.x + lw * 0.55, it.by + lh + 6, 38);
      let best = null;
      for (const c of cands) {
        const halfW = lw / 2;
        const cx = Math.max(halfW + 4, Math.min(w - halfW - 4, c.cx));
        const by = Math.max(lh + 4, Math.min(h - 4, c.by));
        const rc = rectAt(cx, by);
        let pen = c.cost + Math.abs(cx - c.cx) * 0.4;
        for (const o of placed) pen += overlapArea(rc, o) * 4;
        for (const o of others) pen += overlapArea(rc, o) * 4;
        for (const o of hud) pen += overlapArea(rc, o) * 6;
        if (rc.t < 64) pen += 800;
        if (!best || pen < best.pen) best = { cx, by, pen };
      }
      const finalRect = rectAt(best.cx, best.by);
      const drawerEl = $("side-drawer");
      let covered = false;
      if (drawerEl && !drawerEl.classList.contains("closed")) {
        const d = drawerEl.getBoundingClientRect();
        covered = overlapArea(finalRect, { l: d.left, r: d.right, t: d.top, b: d.bottom }) > 0;
      }
      it.rec.label.style.visibility = covered ? "hidden" : "";
      placed.push(finalRect);
      it.rec.label.style.transform = 'translate(' + Math.round(best.cx) + 'px,' + Math.round(best.by) + 'px) translate(-50%,-100%)';
    }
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
        if (rec.label) rec.label.remove();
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
      const isStale = isLeader && state.staleLeaders.has(nd.id);
      const isCand = nd.alive && (nd.role === "Candidate" || nd.role === "PreCandidate");
      rec.kind = !nd.alive ? "offline" : isStale ? "stale" : isLeader ? "leader" : isCand ? "candidate" : "follower";

      rec.targetLift = !nd.alive ? -1.32 : isStale ? 0.1 : isLeader ? 0.38 : isCand ? 0.16 : 0.0;
      rec.crown.visible = isLeader && !isStale;
      rec.staleRing.visible = isStale;
      rec.candRing.visible = isCand;

      const setCore = (color, emissive, intensity, glowHex, glowOpacity, glowScale) => {
        rec.coreMat.color.setHex(color);
        if (rec.coreMat.emissive) { rec.coreMat.emissive.setHex(emissive); rec.coreMat.emissiveIntensity = intensity; }
        rec.glow.material.color.setHex(glowHex);
        rec.glow.material.opacity = glowOpacity;
        rec.glow.scale.set(glowScale, glowScale * 1.2, 1);
        rec.glow.visible = glowOpacity > 0;
      };
      if (nd.alive) {
        rec.glassMat.opacity = 0.48;
        rec.glassMat.color.setHex(0xf3f6f8);
      }
      if (!nd.alive) {
        setCore(0x3a332e, 0x000000, 0, 0x000000, 0, 1);
        rec.glassMat.opacity = 1.0;
        rec.glassMat.color.setHex(0x6b6058);
      } else if (isStale) {
        setCore(0x745543, 0x9a5a30, 0.35, 0xc07a48, 0.0, 1.6);
      } else if (isLeader) {
        setCore(0xff9a2e, 0xff7a18, 3.1, 0xff9a3c, 0.55, 2.0);
        leaderRec = rec;
      } else if (isCand) {
        setCore(0x119a9f, 0x14b8cc, 2.0, 0x1fb3b8, 0.42, 1.9);
      } else {
        setCore(0x1f6fb8, 0x1d6cb0, 1.6, 0x2f7fc4, 0.28, 1.45);
      }

      this.updateNodeLabel(rec, nd, isStale);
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
          const mat = new THREE.MeshStandardMaterial({ color: 0x6f6256, metalness: 0.55, roughness: 0.38 });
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
      this.spawnRipple(fromRec.pos, 0x0f8596, 1.65, 0.16);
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
      const staleTip = nd.alive && state.staleLeaders.has(nd.id);
      tip.innerHTML = '<div class="ht-title">Node ' + nd.id + ' · ' + (!nd.alive ? 'Offline' : staleTip ? 'Stale leader (no quorum)' : nd.role) + '</div>' +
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
    const dt = Math.min(0.5, Math.max(0, (now - this.lastFrame) / 1000));
    this.lastFrame = now;

    // Damped spring camera interpolation
    const ease = state.reducedMotion ? 1 : 1 - Math.exp(-dt * 6.5);
    this.cam.yaw += (this.cam.targetYaw - this.cam.yaw) * ease;
    this.cam.pitch += (this.cam.targetPitch - this.cam.pitch) * ease;
    this.cam.dist += (this.cam.targetDist - this.cam.dist) * ease;
    this.cam.look.lerp(this.cam.targetLook, ease);
    this.cam.pulse *= Math.pow(0.04, dt);

    // Keep the cluster in the uncovered area while the desktop inspector is open.
    const hostW = this.host.clientWidth || window.innerWidth;
    const drawer = $("side-drawer");
    const drawerOpen = !state.inIntro && hostW > 780 && drawer && !drawer.classList.contains("closed");
    if (this.drawerShift === undefined) this.drawerShift = 0;
    this.drawerShift += ((drawerOpen ? 1 : 0) - this.drawerShift) * (state.reducedMotion ? 1 : Math.min(1, dt * 8));
    const r = (this.cam.dist - this.cam.pulse) * (1 + 0.32 * this.drawerShift);
    const viewLook = this.cam.look.clone();
    if (this.drawerShift > 0.0001) {
      const occupied = drawer ? drawer.offsetWidth + 24 : 416;
      const aspect = hostW / Math.max(1, this.host.clientHeight || window.innerHeight);
      const visibleW = 2 * r * Math.tan(THREE.MathUtils.degToRad(this.camera.fov / 2)) * aspect;
      const shift = visibleW * (occupied / hostW) * 0.5 * this.drawerShift;
      viewLook.x += Math.cos(this.cam.yaw) * shift;
      viewLook.z -= Math.sin(this.cam.yaw) * shift;
    }
    if (this.useWebGL) {
      const summary = $("mobile-summary");
      const showSummary = summary && !summary.classList.contains("hidden") && getComputedStyle(summary).display !== "none";
      const hostH = this.host.clientHeight || window.innerHeight;
      const offset = showSummary ? Math.round(hostH * 0.065) : 0;
      const key = offset ? hostW + ":" + hostH + ":" + offset : "";
      if ((this.viewOffsetKey || "") !== key) {
        if (offset) this.camera.setViewOffset(hostW, hostH, 0, offset, hostW, hostH);
        else this.camera.clearViewOffset();
        this.viewOffsetKey = key;
      }
    }
    this.camera.position.set(
      viewLook.x + r * Math.cos(this.cam.pitch) * Math.sin(this.cam.yaw),
      viewLook.y + r * Math.sin(this.cam.pitch),
      viewLook.z + r * Math.cos(this.cam.pitch) * Math.cos(this.cam.yaw)
    );
    this.camera.lookAt(viewLook);

    // Update node monolith springs
    for (const rec of this.nodes.values()) {
      const k = 42, damp = 9;
      // Substep so slow frames keep real-time motion without destabilizing the spring.
      const steps = Math.max(1, Math.ceil(dt / 0.016));
      const h = dt / steps;
      for (let i = 0; i < steps; i++) {
        const acc = (rec.targetLift - rec.lift) * k - rec.liftVel * damp;
        rec.liftVel += acc * h;
        rec.lift += rec.liftVel * h;
      }
      if (state.reducedMotion) rec.lift = rec.targetLift;
      rec.bodyGroup.position.y = rec.lift;

      if (!state.reducedMotion) {
        rec.core.rotation.y = now * 0.0008;
        if (rec.crown.visible) rec.crown.rotation.z = now * 0.0009;
      }
      // Candidate cores pulse teal only while the node really is a candidate.
      if (rec.kind === "candidate") {
        const pulse = state.reducedMotion ? 0.5 : 0.5 + 0.5 * Math.sin(now * 0.007);
        rec.coreMat.color.setRGB(0.01 + pulse * 0.03, 0.34 + pulse * 0.25, 0.37 + pulse * 0.23);
        rec.glow.material.opacity = 0.25 + pulse * 0.25;
        if (rec.candRing) {
          rec.candRing.material.opacity = 0.45 + pulse * 0.5;
          const sc = 1 + pulse * 0.08;
          rec.candRing.scale.set(sc, sc, 1);
        }
      }
    }
    if (this.useWebGL) this.updateLabels();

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

      const col = lk.tear > 0.25 ? 0xc0392b : 0x6f6256;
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
      rp.mesh.material.opacity = (1 - raw) * 0.65;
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
  $("mobile-summary").classList.remove("hidden");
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
  $("mobile-summary").classList.add("hidden");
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
  $("ins-role").textContent = !nd.alive ? "Offline" : state.staleLeaders.has(nd.id) ? "Stale leader (no quorum)" : nd.role;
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

function parseSummary(e) {
  const sum = e.summary || "";
  let m = /^PUT (\S+?)=(.*)$/s.exec(sum);
  if (m) return { op: "PUT", key: m[1], val: m[2] };
  m = /^DEL (\S+)$/.exec(sum);
  if (m) return { op: "DEL", key: m[1], val: "" };
  m = /^CAS (\S+)$/.exec(sum);
  if (m) return { op: "CAS", key: m[1], val: "" };
  m = /^TXN\b\s*(.*)$/.exec(sum);
  if (m) return { op: "TXN", key: "", val: m[1] || "atomic txn" };
  m = /^COMPACT\b\s*(.*)$/.exec(sum);
  if (m) return { op: "COMPACT", key: "", val: m[1] };
  if (e.type === "noop" || sum === "leader_noop") return { op: "NOOP", key: "", val: "leader no-op" };
  if (e.type === "conf") return { op: "CONF", key: "", val: "membership change" };
  return { op: "CMD", key: "", val: sum };
}

function renderLogs() {
  const nodes = state.cluster?.nodes || [];
  const clusterCommit = Math.max(0, ...nodes.filter((n) => n.alive).map((n) => n.commit_index || 0));
  const clusterLast = Math.max(0, ...nodes.filter((n) => n.alive).map((n) => n.last_index || 0));
  $("log-rows").innerHTML = nodes.map((nd) => {
    const isStale = state.staleLeaders.has(nd.id);
    const cls = !nd.alive ? "dead" : isStale ? "stale" : nd.role === "Leader" ? "leader" : "";
    const roleText = !nd.alive ? "Offline" : isStale ? "Stale leader" : nd.role === "PreCandidate" ? "Pre-vote" : nd.role;
    const entries = nd.log_entries || [];
    const snap = nd.snapshot_index || 0;
    const lagging = nd.alive && ((nd.last_index || 0) < clusterLast || (nd.commit_index || 0) < clusterCommit);
    let tape = "";
    if (snap > 0) {
      tape += '<div class="lsnap" title="Entries up to index ' + snap + ' were compacted into a snapshot">Snapshot ≤ ' + snap + '</div>';
    }
    if (entries.length === 0) {
      let note;
      if (!nd.alive) note = "Node is offline";
      else if (lagging) note = "Catching up…";
      else if (snap > 0 && (nd.last_index || 0) <= snap) note = "All entries compacted into the snapshot";
      else if ((nd.last_index || 0) === 0) note = "Log is empty";
      else note = "No entries available";
      tape += '<div class="lempty">' + note + '</div>';
    } else {
      tape += entries.map((e) => {
        const p = parseSummary(e);
        const full = "#" + e.index + " · term " + e.term + " · " + p.op + (p.key ? " " + p.key : "") + (p.val ? " = " + p.val : "");
        return '<div class="lentry ' + (e.committed ? 'committed' : 'uncommitted') + '" title="' + escapeHtml(full) + '">' +
          '<span class="l-idx mono">#' + e.index + '</span>' +
          '<span class="l-term mono">T' + e.term + '</span>' +
          '<span class="l-op ' + p.op.toLowerCase() + '">' + p.op + '</span>' +
          '<span class="l-kv">' + (p.key ? '<span class="l-key mono">' + escapeHtml(p.key) + '</span>' : '') +
          (p.val ? '<span class="l-val mono">' + (p.key ? "= " : "") + escapeHtml(p.val) + '</span>' : '') + '</span>' +
          '</div>';
      }).join("");
    }
    const lag = lagging ? '<span class="lag-chip">catching up</span>' : '';
    return '<div class="log-node-block"><div class="log-node-head ' + cls + '"><span>Node ' + nd.id + ' · ' + roleText + ' · term ' + nd.term + lag + '</span><span class="mono muted">commit ' + nd.commit_index + '</span></div><div class="log-tape">' + tape + '</div></div>';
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
  let maxTerm = 0, maxCommit = 0;
  for (const nd of nodes) {
    if (nd.alive && nd.term > maxTerm) maxTerm = nd.term;
    if (nd.alive && nd.commit_index > maxCommit) maxCommit = nd.commit_index;
  }
  const lv = classifyLeaders(nodes, state.cutSet);
  state.staleLeaders = lv.stale;
  state.leaderView = lv;
  const leaderId = lv.active
    ? lv.active.id
    : (nodes.length === 1 && nodes[0].alive && nodes[0].leader_id ? nodes[0].leader_id : 0);
  // The pill term is the term of the leader that holds quorum (falls back to the
  // highest live term while an election is in flight).
  const pillTerm = lv.active ? lv.active.term : maxTerm;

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

  $("m-term").textContent = String(pillTerm);
  $("m-leader").textContent = leaderId ? "N" + leaderId : "Electing";
  const staleNote = $("m-stale");
  if (staleNote) {
    if (lv.stale.size) {
      const parts = [...lv.stale].sort((a, b) => a - b).map((id) => {
        const n = nodes.find((x) => x.id === id);
        return "N" + id + " · term " + (n ? n.term : "?");
      });
      staleNote.textContent = "Stale leader " + parts.join(", ") + " (no quorum)";
      staleNote.classList.remove("hidden");
    } else {
      staleNote.classList.add("hidden");
    }
  }
  $("m-commit").textContent = String(maxCommit);
  $("m-tput").textContent = (snap.throughput_ops_sec || 0).toFixed(1) + "/s";

  $("mobile-commit").textContent = String(maxCommit);
  $("mobile-tput").textContent = (snap.throughput_ops_sec || 0).toFixed(1) + "/s";
  const mobileNodes = $("mobile-summary-nodes");
  const mobileHtml = nodes.map((nd) => {
    const stale = nd.alive && lv.stale.has(nd.id);
    const kind = !nd.alive ? "offline" : stale ? "stale" : nd.role === "Leader" ? "leader" : (nd.role === "Candidate" || nd.role === "PreCandidate") ? "candidate" : "follower";
    const role = !nd.alive ? "Offline" : stale ? "Stale" : nd.role === "PreCandidate" ? "Pre-vote" : nd.role === "Candidate" ? "Candidate" : nd.role;
    return '<button class="mobile-summary-node ' + kind + '" data-node="' + Number(nd.id) + '"><b>N' + Number(nd.id) + '</b><span>' + escapeHtml(role) + '</span><span class="ms-term">t' + Number(nd.term) + '</span></button>';
  }).join("");
  if (mobileNodes.dataset.html !== mobileHtml) {
    mobileNodes.innerHTML = mobileHtml;
    mobileNodes.dataset.html = mobileHtml;
  }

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
$("mobile-summary-nodes").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-node]");
  if (!btn) return;
  const id = Number(btn.dataset.node);
  state.selectedNode = id;
  scene.focusNode(id);
  openDrawer("node");
  renderInspector();
});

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
