// A small set of line icons. The markup here is constant, never built from event data.
const NS = "http://www.w3.org/2000/svg";
const PATHS = {
  stack: "M12 3 3 8l9 5 9-5-9-5ZM3 13l9 5 9-5M3 17.5l9 5 9-5",
  fork: "M12 9v4m0 0-6 3m6-3 6 3M12 3a3 3 0 1 1 0 6 3 3 0 0 1 0-6ZM6 15a3 3 0 1 1 0 6 3 3 0 0 1 0-6ZM18 15a3 3 0 1 1 0 6 3 3 0 0 1 0-6Z",
  check: "m5 12.5 4.5 4.5L19 7.5",
  block: "M12 3a9 9 0 1 1 0 18 9 9 0 0 1 0-18ZM5.7 5.7l12.6 12.6",
  search: "M11 4a7 7 0 1 1 0 14 7 7 0 0 1 0-14Zm5 12 4.5 4.5",
  link: "M9.5 14.5l5-5M10 6.5l1.5-1.5a4 4 0 0 1 5.5 5.5L15.5 12M14 17.5 12.5 19A4 4 0 0 1 7 13.5L8.500 12",
  branch: "M6 3a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM18 3a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM6 16a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM6 8v8M18 8c0 4-6 4-12 6",
  radio: "M12 10.500a1.500 1.500 0 1 1 0 3 1.500 1.500 0 0 1 0-3ZM8 8a5.500 5.500 0 0 0 0 8M16 8a5.500 5.500 0 0 1 0 8M5 5a10 10 0 0 0 0 14M19 5a10 10 0 0 1 0 14",
  target: "M12 3a9 9 0 1 1 0 18 9 9 0 0 1 0-18ZM12 7.500a4.500 4.500 0 1 1 0 9 4.500 4.500 0 0 1 0-9ZM12 11a1 1 0 1 1 0 2 1 1 0 0 1 0-2Z",
  flag: "M6 21V4m0 0c5-2 7 2 12 0v9c-5 2-7-2-12 0",
  shield: "M12 3 5 6v5.500c0 4.500 3 7.500 7 9.500 4-2 7-5 7-9.500V6l-7-3Zm-3 9 2.200 2.200L15.500 10",
  nodes: "M12 3a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM5 16a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM19 16a2.500 2.500 0 1 1 0 5 2.500 2.500 0 0 1 0-5ZM12 8v4m-7 4v-1.500a2.500 2.500 0 0 1 2.500-2.500h9a2.500 2.500 0 0 1 2.500 2.500V16",
  cube: "M12 3l8 4.500v9L12 21l-8-4.500v-9L12 3Zm-8 4.500 8 4.500m0 0 8-4.500M12 12v9",
  question: "M12 3a9 9 0 1 1 0 18 9 9 0 0 1 0-18Zm-2.500 7a2.500 2.500 0 1 1 3.800 2.100c-.8.500-1.300 1-1.300 1.900M12 17.200v.1",
};

export function iconPath(name) {
  return PATHS[name] ?? PATHS.question;
}

export function icon(name, className = "") {
  const node = document.createElementNS(NS, "svg");
  node.setAttribute("viewBox", "0 0 24 24");
  node.setAttribute("aria-hidden", "true");
  node.setAttribute("class", `icon ${className}`.trim());
  const path = document.createElementNS(NS, "path");
  path.setAttribute("d", iconPath(name));
  node.append(path);
  return node;
}
