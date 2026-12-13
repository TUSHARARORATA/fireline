// Makes every image the README, the deck and the submission use, from the real run.
//
//   node scripts/make-media.mjs [dashboard url]     default http://127.0.0.1:8020/ (the live dashboard)
//
// Writes to docs/img/: dashboard views, phone view, one recommendation card, the architecture picture,
// an animated GIF of the dashboard, the thumbnail (1200x800, 3:2), the video poster and gallery images.
import { chromium } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";

const ROOT = process.cwd();
const IMG = join(ROOT, "docs", "img");
const FRAMES = join(ROOT, "media-build", "frames");
mkdirSync(IMG, { recursive: true });
const url = process.argv[2] || "http://127.0.0.1:8020/";
const R = JSON.parse(readFileSync(join(ROOT, "docs", "data", "results.json"), "utf8"));
const n = (v) => Number(v).toLocaleString("en-US");

const browser = await chromium.launch();
const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
const tab = await ctx.newPage();

async function openDashboard(width = 1440, height = 900) {
  await tab.setViewportSize({ width, height });
  await tab.goto(url, { waitUntil: "domcontentloaded" });
  await tab.waitForSelector(".card", { state: "attached", timeout: 180000 });
  await tab.waitForLoadState("networkidle", { timeout: 60000 }).catch(() => {});
  await tab.waitForTimeout(3500); // map tiles fade in after loading
}
const jpg = (file) => ({ path: join(IMG, file), type: "jpeg", quality: 88 });
const html = (body, w, h) => `<html><head><meta charset="utf-8"><style>
  body{margin:0;width:${w}px;height:${h}px;background:#0f1419;color:#eef2f5;font-family:-apple-system,Helvetica,Arial,sans-serif;overflow:hidden}
  .box{background:#182029;border:2px solid #2c3a47;border-radius:16px;padding:16px 18px}
  .t{font-weight:700;color:#ff8a3d} .m{color:#b4c0cb}</style></head><body>${body}</body></html>`;
async function shotHtml(body, file, w, h) {
  await tab.setViewportSize({ width: w, height: h });
  await tab.setContent(html(body, w, h), { waitUntil: "load" });
  await tab.screenshot(file.endsWith(".png") ? { path: join(IMG, file) } : jpg(file));
}

try {
  await openDashboard();
  await tab.screenshot(jpg("dashboard.jpg"));
  await tab.getByRole("button", { name: /^Isolate review/ }).click();
  await tab.waitForTimeout(1500);
  await tab.screenshot(jpg("dashboard-isolate.jpg"));
  await tab.locator(".card").first().screenshot(jpg("card.jpg"));
  await tab.getByRole("button", { name: /^All/ }).click();

  // Animated GIF: the filters and the list, as an operator would use them.
  rmSync(FRAMES, { recursive: true, force: true });
  mkdirSync(FRAMES, { recursive: true });
  let f = 0;
  const frame = async (hold = 1) => { for (let i = 0; i < hold; i++) await tab.screenshot({ path: join(FRAMES, `f${String(f++).padStart(3, "0")}.png`) }); };
  await frame(3);
  for (const label of [/^Isolate review/, /^Send patrol/, /^Watch/, /^All/]) {
    await tab.getByRole("button", { name: label }).click();
    await tab.waitForTimeout(900);
    await frame(3);
  }
  for (let y = 0; y < 5; y++) {
    await tab.locator("#list").evaluate((el) => el.scrollBy(0, 260));
    await tab.waitForTimeout(300);
    await frame(1);
  }
  execFileSync("ffmpeg", ["-y", "-loglevel", "error", "-framerate", "2", "-i", join(FRAMES, "f%03d.png"),
    "-vf", "fps=6,scale=960:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer",
    "-loop", "0", join(IMG, "dashboard.gif")]);
  rmSync(join(ROOT, "media-build"), { recursive: true, force: true });

  await openDashboard(390, 844);
  await tab.screenshot(jpg("phone.jpg"));

  // Architecture picture (the README also has it as a mermaid diagram).
  const box = (x, y, w, h, title, body, color = "#ff8a3d") =>
    `<div class="box" style="position:absolute;left:${x}px;top:${y}px;width:${w}px;height:${h}px;box-sizing:border-box;border-color:${color}">
      <div class="t" style="color:${color};font-size:22px">${title}</div><div class="m" style="font-size:17px;margin-top:6px;line-height:1.35">${body}</div></div>`;
  const arrow = (x, y, w) => `<div style="position:absolute;left:${x}px;top:${y}px;width:${w}px;height:4px;background:#6cb6ff"></div><div style="position:absolute;left:${x + w - 4}px;top:${y - 8}px;border-left:16px solid #6cb6ff;border-top:10px solid transparent;border-bottom:10px solid transparent"></div>`;
  await shotHtml(`
    <div style="position:absolute;left:50px;top:28px;font-size:38px;font-weight:800">How FireLine works <span class="m" style="font-size:22px;font-weight:400">· everything inside Confluent Cloud except the feeds</span></div>
    ${box(40, 120, 330, 420, "Real feeds", "NASA FIRMS VIIRS hotspots<br>OpenStreetMap substations (2,821)<br>Open-Meteo wind, gusts, humidity<br>&nbsp;&nbsp;via managed HTTP Source connector<br>NSW RFS + VIC Emergency incidents<br><br>Kafka topics, Avro / JSON Schema in Schema Registry", "#6cb6ff")}
    ${arrow(372, 330, 56)}
    ${box(430, 120, 400, 420, "Flink SQL", "6-hour windows per 2 km heat site<br>7-day heat memory: steel mills and gas plants are hot every day<br>Temporal join: the wind at that time<br>Grid join + haversine: substations within 10 km<br>Upwind test: bearing vs wind<br>Rule score 0-10 per substation", "#ff8a3d")}
    ${arrow(832, 330, 56)}
    ${box(890, 120, 400, 420, "Streaming Agent", "CREATE AGENT on Claude hosted in Confluent<br>Tool: Real-Time Context Engine (MCP)<br>&nbsp;&nbsp;official incidents near the asset<br>&nbsp;&nbsp;earlier operator decisions<br>Hard gates from Flink + SQL guardrail<br>ISOLATE REVIEW / SEND PATROL / WATCH / NO ACTION", "#ffb547")}
    ${arrow(1292, 330, 56)}
    ${box(1350, 120, 330, 420, "Control room", "Lightning Tables serve the dashboard<br>Map + evidence for every call<br>Confirm / Dismiss written to Kafka<br>The agent reads those decisions on its next run", "#4fd18b")}
    <div style="position:absolute;left:1230px;top:560px;width:450px;font-size:18px;text-align:right" class="m">Operator decisions go back to Kafka; the agent reads them next run</div>
    <div style="position:absolute;left:50px;bottom:34px;font-size:20px" class="m">Real run: ${n(R.inputs.hotspots_7d)} hotspots · ${n(R.flink.substation_windows_scored)} substation windows scored · ${n(R.flink.windows_recognised_as_industrial_heat)} recognised as industrial heat · ${n(R.agent.recommendations)} agent recommendations</div>`,
    "architecture.jpg", 1720, 680);

  // Thumbnail and video poster.
  const brand = (w, h, line, sub) => `
    <div style="width:${w}px;height:${h}px;background:radial-gradient(circle at 78% 30%,#5a2a12 0,#0f1419 55%);position:relative;box-sizing:border-box;padding:0 ${Math.round(w * 0.075)}px;display:flex;flex-direction:column;justify-content:center">
      <div style="font-size:${Math.round(w * 0.095)}px;font-weight:800;line-height:1"><span style="color:#ff8a3d">&#9650;</span> FireLine</div>
      <div style="font-size:${Math.round(w * 0.036)}px;color:#ffd2b3;margin:${Math.round(h * 0.03)}px 0 ${Math.round(h * 0.05)}px">${line}</div>
      <div style="display:flex;gap:14px;flex-wrap:wrap;font-size:${Math.round(w * 0.022)}px;font-weight:600">
        <span style="background:#7a2e10;padding:10px 20px;border-radius:12px">NASA hotspots</span>
        <span style="background:#7a2e10;padding:10px 20px;border-radius:12px">Live wind</span>
        <span style="background:#7a2e10;padding:10px 20px;border-radius:12px">Official incidents</span>
        <span style="background:#1f5136;padding:10px 20px;border-radius:12px">Streaming Agent</span></div>
      <div style="position:absolute;bottom:${Math.round(h * 0.06)}px;left:${Math.round(w * 0.075)}px;font-size:${Math.round(w * 0.02)}px;color:#cbd5e1">${sub}</div></div>`;
  await shotHtml(brand(1200, 800, "Bushfire risk to every substation, in real time", `${n(R.inputs.substations_watched)} substations · NSW + Victoria · Confluent Flink + Streaming Agents + Lightning Tables`), "thumbnail.png", 1200, 800);
  await shotHtml(brand(1920, 1080, "Bushfire risk to every substation, in real time", "&#9654; Play the demo"), "video-poster.jpg", 1920, 1080);
} finally {
  await browser.close();
}

for (const name of ["dashboard", "dashboard-isolate", "architecture", "phone"]) {
  execFileSync("ffmpeg", ["-y", "-loglevel", "error", "-i", join(IMG, `${name}.jpg`), "-vf",
    "scale=1200:800:force_original_aspect_ratio=decrease,pad=1200:800:(ow-iw)/2:(oh-ih)/2:color=0x0f1419", join(IMG, `gallery-${name}.jpg`)]);
}
console.log("Media written to docs/img/");
