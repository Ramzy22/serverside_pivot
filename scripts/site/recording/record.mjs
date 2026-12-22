// Films a page with headless Chrome. Needs Node 22 and ffmpeg.
//   node record.mjs <chrome> <url> <out folder> [seconds] [width] [height] [scale] [wait ms]
// Writes frames and frames.txt, a list that ffmpeg reads with each frame's real duration.
import { spawn } from 'node:child_process';
import { mkdirSync, writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const [chrome, url, out, seconds = '10', width = '1280', height = '640', scale = '1.5', wait = '9000'] = process.argv.slice(2);
mkdirSync(out, { recursive: true });
const port = 9400 + Math.floor(Math.random() * 400);
const browser = spawn(chrome, ['--headless=new', `--remote-debugging-port=${port}`, `--user-data-dir=${mkdtempSync(join(tmpdir(), 'rec-'))}`,
    '--hide-scrollbars', '--no-first-run', `--window-size=${width},${height}`, 'about:blank'], { stdio: 'ignore' });
const sleep = ms => new Promise(r => setTimeout(r, ms));
try {
    let page;
    for (let i = 0; i < 60 && !page; i += 1) {
        await sleep(250);
        page = await fetch(`http://127.0.0.1:${port}/json`).then(r => r.json()).then(t => t.find(x => x.type === 'page')).catch(() => null);
    }
    const socket = new WebSocket(page.webSocketDebuggerUrl);
    await new Promise(r => { socket.onopen = r; });
    let id = 0;
    const waiting = new Map();
    socket.onmessage = ({ data }) => { const m = JSON.parse(data); if (m.id) { waiting.get(m.id)?.(m.result); waiting.delete(m.id); } };
    const send = (method, params = {}) => new Promise(r => { id += 1; waiting.set(id, r); socket.send(JSON.stringify({ id, method, params })); });
    await send('Emulation.setDeviceMetricsOverride', { width: +width, height: +height, deviceScaleFactor: +scale, mobile: false });
    await send('Page.navigate', { url });
    await sleep(+wait);
    const list = [];
    const start = performance.now();
    let last = start;
    for (let n = 0; last - start < +seconds * 1000; n += 1) {
        const { data } = await send('Page.captureScreenshot', { format: 'jpeg', quality: 96, optimizeForSpeed: true });
        const name = `f${String(n).padStart(4, '0')}.jpg`;
        writeFileSync(join(out, name), Buffer.from(data, 'base64'));
        const now = performance.now();
        list.push(`file ${name}\nduration ${((now - last) / 1000).toFixed(4)}`);
        last = now;
        if (+seconds < 0.5) break;
    }
    writeFileSync(join(out, 'frames.txt'), list.join('\n') + '\n');
    console.log(`${list.length} frames in ${((last - start) / 1000).toFixed(1)} s`);
    socket.close();
} finally {
    browser.kill();
}
