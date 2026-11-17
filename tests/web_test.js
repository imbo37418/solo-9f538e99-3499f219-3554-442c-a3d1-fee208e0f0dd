// 网页行为验证：用 jsdom 加载真实页面，拦截 fetch 注入排队/拒绝数据，
// 检查配置项、状态文案、试传失败展示。
// 运行：
//   curl -s http://127.0.0.1:18000/ -o /tmp/page.html
//   npm install jsdom   （在任意临时目录）
//   NODE_PATH=<临时目录>/node_modules node tests/web_test.js
const fs = require("fs");
const { JSDOM, VirtualConsole } = require("jsdom");

const PAGE = process.env.PAGE_HTML || "/tmp/page.html";
const html = fs.readFileSync(PAGE, "utf-8");
const failures = [];
function check(name, cond, detail = "") {
  console.log(`[${cond ? "ok " : "FAIL"}] ${name}${detail ? "  " + detail : ""}`);
  if (!cond) failures.push(name);
}

const snap = {
  listening: true, listen_error: null, in_slot: 1, waiting_count: 2,
  queue_pos: {"2": 1, "3": 2},
  config: {
    listen_host: "0.0.0.0", listen_port: 7000, target_host: "receiver",
    target_port: 9000, up_delay_ms: 300, down_delay_ms: 300,
    max_active: 2, max_waiting: 4, max_wait_s: 5,
  },
  active: [
    {id: 1, client: "10.0.0.1:1111", state: "active", error: null,
     target: "receiver:9000", up_delay_ms: 300, down_delay_ms: 300,
     started_at: Date.now() / 1000 - 2, admitted_at: Date.now() / 1000 - 2,
     ended_at: null, wait_s: null,
     up: {bytes: 100, peak: 64, queued: 0}, down: {bytes: 10, peak: 10, queued: 0},
     receipt: "WELCOME"},
    {id: 2, client: "10.0.0.2:2222", state: "waiting", error: null,
     target: "receiver:9000", up_delay_ms: 300, down_delay_ms: 300,
     started_at: Date.now() / 1000 - 1.5, admitted_at: null, ended_at: null,
     wait_s: null, up: {bytes: 0, peak: 0, queued: 0},
     down: {bytes: 0, peak: 0, queued: 0}, receipt: ""},
    {id: 3, client: "10.0.0.3:3333", state: "waiting", error: null,
     target: "receiver:9000", up_delay_ms: 300, down_delay_ms: 300,
     started_at: Date.now() / 1000 - 1.0, admitted_at: null, ended_at: null,
     wait_s: null, up: {bytes: 0, peak: 0, queued: 0},
     down: {bytes: 0, peak: 0, queued: 0}, receipt: ""},
  ],
  history: [
    {id: 4, client: "10.0.0.4:4444", state: "rejected", error: null,
     target: "receiver:9000", up_delay_ms: 300, down_delay_ms: 300,
     started_at: Date.now() / 1000 - 5, admitted_at: null,
     ended_at: Date.now() / 1000 - 2, wait_s: 3,
     up: {bytes: 0, peak: 0, queued: 0},
     down: {bytes: 0, peak: 0, queued: 0},
     receipt: "", reason: "rejected: waiting queue full (4 waiting)"},
  ],
};
snap.history[0].error = "rejected: waiting queue full (4 waiting)";

const uploadResult = {
  file_name: "a.bin", bytes_sent: 4096, ok: false, welcome: "", receipt: "",
  state: "rejected", reason: "rejected: waiting queue full (4 waiting)",
  wait_s: 0, duration_ms: 12,
};

const vc = new VirtualConsole();
vc.on("jsdomError", (e) => console.log("jsdomError:", e.message));
const dom = new JSDOM(html, {
  runScripts: "dangerously",
  url: "http://127.0.0.1:8000/",
  virtualConsole: vc,
  beforeParse(window) {
    window.fetch = async (url, opts) => {
      if (url === "/api/config") return {ok: true, json: async () => snap};
      if (url === "/api/connections") return {ok: true, json: async () => snap};
      if (url === "/api/test-upload")
        return {ok: true, status: 200, json: async () => uploadResult};
      return {ok: true, json: async () => ({})};
    };
  },
});

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

(async () => {
  await sleep(300);
  const w = dom.window, d = w.document;

  check("config inputs exist",
    ["max_active", "max_waiting", "max_wait_s"].every((k) => d.getElementById(k)));
  check("config values loaded from API",
    d.getElementById("max_active").value === "2"
    && d.getElementById("max_waiting").value === "4"
    && d.getElementById("max_wait_s").value === "5",
    [d.getElementById("max_active").value,
     d.getElementById("max_waiting").value,
     d.getElementById("max_wait_s").value].join("/"));
  check("config inputs enforce HTML ranges",
    d.getElementById("max_active").min === "1"
    && d.getElementById("max_active").max === "16"
    && d.getElementById("max_waiting").min === "0"
    && d.getElementById("max_waiting").max === "32"
    && d.getElementById("max_wait_s").min === "1"
    && d.getElementById("max_wait_s").max === "30");

  const active = d.getElementById("activeWrap").textContent;
  check("active table shows forwarding state", active.includes("转发中"), active.slice(0, 80));
  check("active table shows queue positions", active.includes("排队中 #1")
    && active.includes("排队中 #2"), active.slice(0, 120));
  check("active table shows waiting duration", active.includes("已等"), active.slice(0, 120));
  check("slot info shows concurrency/queue", d.getElementById("slotInfo").textContent
    .includes("名额 1/2") && d.getElementById("slotInfo").textContent.includes("等待 2/4"),
    d.getElementById("slotInfo").textContent);
  check("history shows rejected state", d.getElementById("histWrap").textContent
    .includes("已拒绝"));
  check("rejection reason visible", d.getElementById("histWrap").textContent
    .includes("waiting queue full"));

  // 试传：等待失败必须显示失败
  let alerted = null;
  w.alert = (m) => { alerted = m; };
  await w.doUpload();
  check("upload without file warns", alerted !== null, String(alerted));

  // 直接触发一次带文件的试传：伪造 files（File 实例，便于 FormData 接受）
  Object.defineProperty(d.getElementById("file"), "files", {
    value: [new w.File([new Uint8Array(16)], "a.bin")], configurable: true,
  });
  await w.doUpload();
  const status = d.getElementById("upStatus").textContent;
  check("failed upload shows failure, not success", status.includes("未成功")
    && !status.includes("完成"), status);
  check("failed upload shows rejection reason",
    status.includes("waiting queue full"), status);
  check("failed upload detail has ok=false",
    JSON.parse(d.getElementById("upResult").textContent).ok === false);

  // 配置校验：越界时不发请求
  let posted = 0;
  const origFetch = w.fetch;
  w.fetch = async (url, opts) => {
    if (url === "/api/config" && opts && opts.method === "POST") posted++;
    return origFetch(url, opts);
  };
  d.getElementById("max_active").value = "17";
  await w.saveConfig();
  check("out-of-range config blocked client-side", posted === 0
    && d.getElementById("cfgStatus").textContent.includes("1～16"),
    d.getElementById("cfgStatus").textContent);
  d.getElementById("max_active").value = "8";
  d.getElementById("max_wait_s").value = "45";
  await w.saveConfig();
  check("out-of-range wait blocked client-side", posted === 0
    && d.getElementById("cfgStatus").textContent.includes("1～30"),
    d.getElementById("cfgStatus").textContent);

  console.log();
  if (failures.length) {
    console.log("FAILED:", failures);
    process.exit(1);
  }
  console.log("ALL WEB CHECKS PASSED");
  dom.window.close();
})();
