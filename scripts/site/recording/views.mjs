// Photographs a view of the Streamlit demo for the home page. Needs Node 22.
//   node views.mjs <chrome> <demo url> <view> <out.png>
import { spawn } from 'node:child_process';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const [chrome, demo, view, out] = process.argv.slice(2);
const port = 9400 + Math.floor(Math.random() * 400);
const browser = spawn(chrome, ['--headless=new', `--remote-debugging-port=${port}`, `--user-data-dir=${mkdtempSync(join(tmpdir(), 'view-'))}`, 'about:blank'], { stdio: 'ignore' });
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
    socket.onmessage = ({ data }) => { const m = JSON.parse(data); if (m.id) waiting.get(m.id)(m.result); };
    const send = (method, params = {}) => new Promise(r => { id += 1; waiting.set(id, r); socket.send(JSON.stringify({ id, method, params })); });
    await send('Emulation.setDeviceMetricsOverride', { width: 1604, height: 1600, deviceScaleFactor: 1.2, mobile: false });
    await send('Page.navigate', { url: `${demo}?view=${view}` });
    await sleep(14000);
    const { result } = await send('Runtime.evaluate', { returnByValue: true, expression: `(() => {
        const e = [...document.querySelectorAll('.st-key-stage [data-testid="stElementContainer"]')].at(-1);
        const r = e.getBoundingClientRect();
        return { x: r.x + scrollX, y: r.y + scrollY, width: r.width, height: r.height };
    })()` });
    console.log(view, JSON.stringify(result.value));
    const { data } = await send('Page.captureScreenshot', { format: 'png', clip: { ...result.value, scale: 1 } });
    writeFileSync(out, Buffer.from(data, 'base64'));
    socket.close();
} finally {
    browser.kill();
}
