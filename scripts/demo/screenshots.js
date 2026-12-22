// Screenshots of a Grafana dashboard at a fixed interval (used by record_gif.py).
// node screenshots.js <url> <outDir> <seconds> <intervalMs>
const { chromium } = require('playwright');
const fs = require('fs');
const path = require('path');

(async () => {
  const [url, outDir, seconds, intervalMs] = process.argv.slice(2);
  fs.mkdirSync(outDir, { recursive: true });
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1280, height: 760 }, deviceScaleFactor: 1 });
  await page.goto(url, { waitUntil: 'networkidle', timeout: 60000 });
  await page.waitForTimeout(4000);
  const end = Date.now() + Number(seconds) * 1000;
  let i = 0;
  while (Date.now() < end) {
    const t0 = Date.now();
    await page.screenshot({ path: path.join(outDir, `frame-${String(i).padStart(4, '0')}.png`) });
    fs.appendFileSync(path.join(outDir, 'times.txt'), `${i} ${t0}\n`);
    i += 1;
    await page.waitForTimeout(Math.max(0, Number(intervalMs) - (Date.now() - t0)));
  }
  await browser.close();
})().catch((e) => { console.error(e); process.exit(1); });
