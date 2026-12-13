// Accessibility check of the dashboard with axe-core (WCAG 2.1 A and AA rules), desktop and phone width.
//   node scripts/check-a11y.mjs [url]     default: http://127.0.0.1:8020/
// Exits 1 if axe finds any violation, and writes a screenshot of each size to /tmp for a visual check.
import { chromium } from "playwright";
import AxeBuilder from "@axe-core/playwright";

const url = process.argv[2] || "http://127.0.0.1:8020/";
const browser = await chromium.launch();
let failed = 0;
for (const [label, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]]) {
  const context = await browser.newContext({ viewport });
  const page = await context.newPage();
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await page.waitForSelector(".card", { state: "attached", timeout: 120000 });
  await page.waitForTimeout(2500);
  const result = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"]).analyze();
  for (const v of result.violations) {
    failed += 1;
    console.log(`${label}: ${v.id} (${v.impact}) ${v.help} -> ${v.nodes.slice(0, 3).map(n => n.target.join(" ")).join(", ")}`);
  }
  await page.screenshot({ path: `/tmp/fireline-${label}.png` });
  console.log(`${label}: ${result.violations.length} violations, ${result.passes.length} rules passed`);
  await context.close();
}
await browser.close();
process.exit(failed ? 1 : 0);
