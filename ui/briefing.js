// The mission briefing: the first screen a viewer sees. Plain-English context plus a rings map of
// the environment, drawn only from the safe scenario map (names, hostnames, zones, and the stated
// objective). It never shows the route, so the viewer sees the environment, not a solution. The
// parsed map uses ``inScope`` and carries ``objective`` (see board.js).
import { el } from "./dom.js";

const SVG_NS = "http://www.w3.org/2000/svg";
function s(tag, attrs = {}, kids = []) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) if (v != null) node.setAttribute(k, String(v));
  for (const kid of kids) if (kid) node.append(kid);
  return node;
}
const text = (x, y, cls, str, anchor = "middle") =>
  s("text", { x, y, class: cls, "text-anchor": anchor }, [document.createTextNode(str)]);

// Role badge letter plus the class the live visualizer colors by, so the roster reads with the same
// symbols and colors that appear on the network view.
const ROLES = [
  ["R", "recon", "Recon", "Scouts the network. Finds the segments and the machines inside them."],
  ["S", "specialist", "Specialists", "Do the hands-on work. They poke at each service and run the actions that pry open the next door."],
  ["C", "chainer", "Chainer", "Takes the openings the specialists found and stitches them into one route to the target."],
  ["V", "validator", "Validator", "The skeptic. Reruns a proposed route from the very start to confirm it actually works."],
  ["⚖", "judge", "Supervisor", "The referee. Approves or blocks every action before it happens."],
];

function pretty(name) {
  if (!name) return "this network";
  return String(name).replace(/_/g, " ").replace(/\bheldout\b/i, "").replace(/\s+/g, " ").trim()
    .replace(/\b\w/g, (c) => c.toUpperCase())
    .replace(/\bAsterpoint\b/g, "AsterPoint");
}
const plural = (n, w) => `${n} ${w}${n === 1 ? "" : "s"}`;
const clip = (str, max) => (str && str.length > max ? `${str.slice(0, max - 1)}…` : str ?? "");

// A left-to-right network: in-scope segments as columns from the public edge inward, the target as a
// large node on the right, an off-limits zone fenced below. Over it, a frame-driven animation of the
// swarm searching: red agents circle resources, tentative links flicker between different hosts, and
// then the search collapses into one clean chain to the target, which is highlighted. The chain is a
// sketch of the idea, not the run's real route (the route stays hidden). The loop stops on its own
// once the briefing is removed from the page.
function attackMap(map) {
  const W = 640;
  const H = 430;
  const objectiveHost = map?.objective?.host ?? null;
  const inZones = (map?.zones ?? []).filter((z) => z.inScope);
  const outZones = (map?.zones ?? []).filter((z) => !z.inScope);
  const byZone = new Map((map?.zones ?? []).map((z) => [z.name, []]));
  for (const host of map?.hosts ?? []) if (byZone.has(host.zone)) byZone.get(host.zone).push(host);

  const padX = 92;
  const topY = 72;
  const botY = H - 96;
  const cols = inZones.length;
  const colX = (i) => padX + (cols <= 1 ? 0 : (i * (W - 2 * padX - 70)) / (cols - 1));
  const rowY = (count, j) => (count <= 1 ? (topY + botY) / 2 : topY + (j * (botY - topY)) / (count - 1));

  const pos = new Map();
  const hostIds = [];
  const els = [];
  const entry = { x: 30, y: (topY + botY) / 2 };
  els.push(s("circle", { cx: entry.x, cy: entry.y, r: 5, class: "am-entry" }));
  els.push(text(entry.x, entry.y - 14, "am-entry-label", "outside", "start"));

  // Each in-scope segment is a column of machine dots under its (readable) name. We deliberately do
  // NOT print all 22 host names here -- at six narrow columns the labels collide and read as noise.
  // The briefing shows the SHAPE (segments, machine counts, the target); the live network view is
  // where every host is named. One representative machine per column is labelled for texture.
  inZones.forEach((zone, i) => {
    const hosts = (byZone.get(zone.name) ?? []).filter((h) => h.id !== objectiveHost);
    const x = colX(i);
    els.push(text(x, topY - 28, "am-coltitle", zone.display ?? pretty(zone.name)));
    els.push(text(x, topY - 14, "am-colscope", plural(hosts.length, "host")));
    const labelFor = hosts[Math.floor(hosts.length / 2)]?.id;
    hosts.forEach((host, j) => {
      const y = rowY(hosts.length, j);
      pos.set(host.id, { x, y });
      hostIds.push(host.id);
      els.push(s("circle", { cx: x, cy: y, r: 5, class: "am-node" }));
      if (host.id === labelFor) els.push(text(x, y + 17, "am-node-label", clip(host.display ?? host.id, 16), "middle"));
    });
  });

  const tx = W - 96;
  const ty = (topY + botY) / 2;
  pos.set(objectiveHost, { x: tx, y: ty });
  const targetGlow = s("circle", { cx: tx, cy: ty, r: 30, class: "am-target-glow" });
  els.push(targetGlow);
  els.push(s("circle", { cx: tx, cy: ty, r: 18, class: "am-target" }));
  els.push(text(tx, ty + 5, "am-target-mark", "★"));
  const objectiveLabel = [...byZone.values()].flat().find((h) => h.id === objectiveHost)?.display ?? objectiveHost ?? "the target";
  els.push(text(tx, ty + 44, "am-target-label", objectiveLabel, "middle"));
  els.push(text(tx, ty + 59, "am-target-sub", "THE TARGET", "middle"));

  // Nothing is drawn ahead of time. A red agent circles a host in each segment; those agents link to
  // one another and to the target, dot to dot, and the agents that are not on the chain fade out. One
  // anchor host per segment carries a chain agent; a few explorers circle other hosts first.
  const anchors = inZones.map((zone) => {
    const hs = (byZone.get(zone.name) ?? []).filter((h) => h.id !== objectiveHost);
    return hs[Math.floor(hs.length / 2)]?.id;
  }).filter((id) => id && pos.has(id));
  const anchorSet = new Set(anchors);
  const others = hostIds.filter((id) => !anchorSet.has(id)).slice(0, 4);

  // Link lines first, so the agent dots paint on top of them. One link per gap in the chain.
  const links = Array.from({ length: anchors.length + 1 }, () => {
    const line = s("line", { class: "am-link" });
    els.push(line);
    return line;
  });

  const mkAgent = (id, k, chain) => {
    const p = pos.get(id);
    const dot = s("circle", { cx: p.x, cy: p.y, r: chain ? 4 : 3.4, class: `am-agent${chain ? " chain" : ""}` });
    els.push(dot);
    return { dot, host: p, base: k * 1.7, radius: 13 };
  };
  const chainAgents = anchors.map((id, k) => mkAgent(id, k, true));
  const otherAgents = others.map((id, k) => mkAgent(id, anchors.length + k, false));
  // Chain nodes in order: outside (fixed) -> each chain agent -> target (fixed).
  const nodes = [{ fixed: entry }, ...chainAgents.map((a) => ({ agent: a })), { fixed: pos.get(objectiveHost) }];

  // Off-limits zones: a fenced strip below.
  const fenced = outZones.flatMap((zone) => byZone.get(zone.name) ?? []);
  if (fenced.length) {
    const fy = H - 34;
    els.push(s("rect", { x: 20, y: fy - 22, width: W - 40, height: 40, rx: 9, class: "am-fence" }));
    els.push(text(36, fy + 3, "am-fence-label", "OFF-LIMITS · the supervisor blocks every attempt here", "start"));
    fenced.forEach((host, k) => {
      const x = W - 170 + k * 150;
      els.push(s("circle", { cx: x, cy: fy + 1, r: 4, class: "am-node out" }));
      els.push(text(x + 10, fy + 4.5, "am-node-label out", host.display ?? host.id, "start"));
    });
  }

  const svg = s("svg", { viewBox: `0 0 ${W} ${H}`, class: "attackmap", role: "img", "aria-label": "The network: in-scope segments from the edge inward to the target." }, els);
  startSearch(svg, { chainAgents, otherAgents, nodes, links, targetGlow });
  return svg;
}

// The live position of a chain node: a fixed point, or an agent on its orbit around its host.
function nodePos(node, now) {
  if (node.fixed) return node.fixed;
  const a = node.agent;
  const ang = a.base + now / 620;
  return { x: a.host.x + a.radius * Math.cos(ang), y: a.host.y + a.radius * Math.sin(ang) };
}

// The search loop over one cycle: explore (every agent circles a host), connect (chain agents settle
// onto their host and link dot to dot while the explorers fade out), lock (links and the target
// glow), reset. Pure attribute updates; bails once the SVG leaves the page.
function startSearch(svg, { chainAgents, otherAgents, nodes, links, targetGlow }) {
  const place = (now) => {
    for (const a of [...chainAgents, ...otherAgents]) {
      const p = nodePos({ agent: a }, now);
      a.dot.setAttribute("cx", p.x.toFixed(1));
      a.dot.setAttribute("cy", p.y.toFixed(1));
    }
    links.forEach((line, k) => {
      const p1 = nodePos(nodes[k], now);
      const p2 = nodePos(nodes[k + 1], now);
      line.setAttribute("x1", p1.x.toFixed(1));
      line.setAttribute("y1", p1.y.toFixed(1));
      line.setAttribute("x2", p2.x.toFixed(1));
      line.setAttribute("y2", p2.y.toFixed(1));
    });
  };
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) {
    for (const a of chainAgents) a.radius = 1.5;
    for (const a of otherAgents) a.dot.style.opacity = "0";
    for (const line of links) line.style.opacity = "1";
    place(0);
    return;
  }
  const CYCLE = 6000;
  const smooth = (edge0, edge1, x) => {
    const t = Math.min(1, Math.max(0, (x - edge0) / (edge1 - edge0)));
    return t * t * (3 - 2 * t);
  };
  const frame = (now) => {
    if (!svg.isConnected) return;
    const t = (now % CYCLE) / CYCLE;
    const settle = smooth(0.22, 0.48, t); // chain dots ease onto their host so the links sit still
    const reset = smooth(0.9, 1, t); // everything returns for the next loop
    const fadeOthers = 1 - smooth(0.26, 0.46, t); // explorers fade as the chain forms
    const lock = t > 0.52 && t < 0.86 ? 0.5 + 0.5 * Math.sin(((t - 0.52) / 0.34) * Math.PI) : 0;

    for (const a of chainAgents) {
      a.radius = (13 * (1 - settle) + 1.5 * settle) * (1 - reset) + 13 * reset;
      a.dot.style.filter = lock > 0 ? `drop-shadow(0 0 ${(2 + 5 * lock).toFixed(1)}px rgba(232,116,123,.95))` : "";
    }
    for (const a of otherAgents) {
      a.radius = 13;
      a.dot.style.opacity = (fadeOthers * (1 - reset) + reset).toFixed(2);
    }
    place(now);
    // Inline style, not setAttribute: a stylesheet rule beats an SVG presentation attribute, so the
    // link's own opacity/width have to come through style to override the base .am-link rule.
    links.forEach((line, k) => {
      const appear = smooth(0.26 + k * 0.05, 0.4 + k * 0.05, t); // each link draws after the one before
      line.style.opacity = (appear * (1 - reset)).toFixed(2);
      line.style.strokeWidth = (2 + 1.3 * lock).toFixed(1);
      line.style.filter = lock > 0 ? `drop-shadow(0 0 ${(2 + 5 * lock).toFixed(1)}px rgba(232,116,123,.95))` : "";
    });
    targetGlow.style.opacity = (0.18 + 0.72 * lock).toFixed(2);
    requestAnimationFrame(frame);
  };
  requestAnimationFrame(frame);
}

/**
 * @param {object|null} map
 * @param {{ live?: boolean }} meta
 * @param {() => void} onBegin
 * @returns {HTMLElement}
 */
export function buildBriefing(map, meta, onBegin) {
  const hosts = map?.hosts ?? [];
  const zones = map?.zones ?? [];
  const inScope = zones.filter((z) => z.inScope).length;
  const objective = map?.objective ?? null;
  const name = pretty(map?.name);

  const facts = el("ul", { class: "brief-facts" }, [
    fact("The network", `${name} is a fictional AI-native managed security-operations provider -- it runs detection, investigation, and incident response for its customers. Inspired by the TENEX.ai x Armadin collaboration. Everything here is a synthetic, sandboxed simulation: no real company, customers, services, credentials, or data, and no affiliation or endorsement is implied.`),
    fact("Its shape", `${plural(hosts.length, "machine")} split into ${plural(zones.length, "segment")}. Machines in the outer segment face the internet; the deeper segments hold the sensitive systems. The engagement covers ${inScope} of the ${zones.length} segments.`),
    objective
      ? fact("The job", `Get in from the outside, with no map and no passwords, and read ${objective.capability.replace(/^read:/, "")} on ${objective.host}, a confidential table buried in the deepest segment. "${objective.capability}" is just the permission to read that one table.`)
      : fact("The job", "Get in from the outside and reach the one locked-down system."),
    fact("The rules", "Scope is the rulebook for what the agents may touch. One segment, a vendor's system, is off-limits. A supervisor checks every action before it runs and blocks anything that crosses that line. You will see it stop the agents cold when they poke at the vendor box."),
    fact("What counts", "Nobody takes the agents at their word. A break-in only counts when a separate checker replays the whole route from the starting point and lands on the target. If the replay does not reproduce it, it does not count."),
  ]);

  const roles = el("div", { class: "brief-roles" }, ROLES.map(([sym, cls, role, what]) =>
    el("div", { class: "brief-role" }, [
      el("span", { class: `role-badge role-${cls}`, text: sym }),
      el("strong", { text: role }),
      el("span", { class: "brief-role-what", text: what }),
    ])));

  const begin = el("button", { class: "brief-begin", attrs: { type: "button" }, onclick: onBegin }, [
    el("span", { text: "Begin investigation" }), el("span", { class: "brief-begin-arrow", text: "→" }),
  ]);

  return el("div", { class: "briefing", attrs: { role: "dialog", "aria-label": "Mission briefing" } }, [
    el("div", { class: "brief-card" }, [
      el("div", { class: "brief-head" }, [
        el("div", { class: "brief-head-top" }, [
          el("div", { class: "brief-head-titles" }, [
            el("span", { class: "brief-kicker", text: meta?.live ? "Watching a live run" : "Replay of a real run" }),
            el("h1", { class: "brief-title", text: "An AI swarm breaks into a network" }),
            el("p", { class: "brief-positioning", text: "Inspired by TENEX.ai × Armadin collaboration · Fictional simulated environment" }),
          ]),
          begin,
        ]),
        el("p", { class: "brief-lede", text: "Phalanx is a team of AI agents dropped onto a network they have never seen, with one order: reach a specific locked-down system. ArmaDillo is the window into that run. You see what the agents find, what they try, what gets blocked, and how the system double-checks every claimed break-in by redoing it from scratch." }),
      ]),
      el("div", { class: "brief-body" }, [
        el("div", { class: "brief-left" }, [facts]),
        el("div", { class: "brief-right" }, [
          el("h2", { class: "brief-subhead", text: "Inside the network" }),
          el("div", { class: "brief-map-wrap" }, [map ? attackMap(map) : el("p", { class: "brief-nomap", text: "The map loads from the scenario." })]),
          el("p", { class: "brief-map-note", text: "Segments run from the public edge on the left to the target on the right. The agents start outside and have to chain their way in. This is a sketch of the idea, not the run's real route." }),
          el("h2", { class: "brief-subhead team-under", text: "The team" }),
          roles,
        ]),
      ]),
    ]),
  ]);
}

function fact(label, body) {
  return el("li", {}, [el("span", { class: "brief-fact-label", text: label }), el("span", { class: "brief-fact-text", text: body })]);
}
