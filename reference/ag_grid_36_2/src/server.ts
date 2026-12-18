import { createHash } from 'node:crypto';
import { createReadStream, existsSync, readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type RequestListener, type ServerResponse } from 'node:http';
import { extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createServer as createViteServer } from 'vite';
import { distinctFilterValues, queryRows, type QueryRequest } from './fixture.ts';

const appRoot = fileURLToPath(new URL('..', import.meta.url));
const fixturePath = fileURLToPath(new URL('../../../tests/data/flagship_parity_rows.json', import.meta.url));
const scrollFixturePath = fileURLToPath(new URL('../../../tests/data/flagship_scroll_rows.json', import.meta.url));
const configPath = join(appRoot, 'reference-config.json');
const rawFixture = readFileSync(fixturePath);
const fixture = JSON.parse(rawFixture.toString('utf8'));
const config = JSON.parse(readFileSync(configPath, 'utf8'));
const fixtureSha256 = createHash('sha256').update(rawFixture).digest('hex');
const rawScrollFixture = readFileSync(scrollFixturePath);
const scrollFixture = JSON.parse(rawScrollFixture.toString('utf8'));
const scrollFixtureSha256 = createHash('sha256').update(rawScrollFixture).digest('hex');
const filterValues = Object.fromEntries(
  (config.filterValueFields as string[]).map((field) => [
    field,
    distinctFilterValues(fixture.rows, field, {}),
  ]),
);
const trace: Array<Record<string, unknown>> = [];
// Opt-in certification mode: serve the grid from the product's SSRM endpoints
// (`register_ssrm_api`, e.g. http://127.0.0.1:8767/v1/ssrm/flagship) instead of the TS processor.
const ssrmBackend = process.env.REFERENCE_SSRM_BACKEND?.replace(/\/+$/, '');

async function forward(route: 'rows' | 'filter-values', payload: unknown): Promise<{ status: number; body: unknown }> {
  const { globalSearch: _ignored, ...request } = payload as Record<string, unknown>;
  const result = await fetch(`${ssrmBackend}/${route}`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(request),
  });
  return { status: result.status, body: await result.json() };
}
const filterValuesTrace: Array<Record<string, unknown>> = [];

function json(response: ServerResponse, status: number, body: unknown): void {
  response.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  response.end(JSON.stringify(body));
}

async function readRequest(request: IncomingMessage): Promise<unknown> {
  let body = '';
  for await (const chunk of request) {
    body += chunk;
    if (body.length > 1_000_000) throw new Error('Request exceeds local reference limit');
  }
  return JSON.parse(body);
}

function staticFallback(request: IncomingMessage, response: ServerResponse): void {
  const pathname = new URL(request.url || '/', 'http://localhost').pathname;
  const requested = pathname === '/' ? 'index.html' : pathname.slice(1);
  const path = resolve(appRoot, 'dist', requested);
  if (!path.startsWith(resolve(appRoot, 'dist') + '\\') && !path.startsWith(resolve(appRoot, 'dist') + '/')) {
    response.writeHead(404).end();
    return;
  }
  if (!existsSync(path)) {
    response.writeHead(404).end();
    return;
  }
  const mime: Record<string, string> = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };
  response.writeHead(200, { 'content-type': `${mime[extname(path)] || 'application/octet-stream'}; charset=utf-8` });
  createReadStream(path).pipe(response);
}

export function createReferenceHandler(fallback: RequestListener = staticFallback): RequestListener {
  return (request, response) => {
    void (async () => {
      const url = new URL(request.url || '/', 'http://localhost');
      const pathname = url.pathname;
      const scrollScenario = url.searchParams.get('scenario') === 'scroll';
      const activeFixture = scrollScenario ? scrollFixture : fixture;
      if (pathname === '/reference-config.json' && request.method === 'GET') {
        json(response, 200, { ...config,
          options: config.options,
          filterValues: scrollScenario
          ? Object.fromEntries((config.filterValueFields as string[]).map((field) => [field, distinctFilterValues(activeFixture.rows, field, {})]))
          : filterValues, fixtureSha256: scrollScenario ? scrollFixtureSha256 : fixtureSha256,
          scrollFixtureSha256 });
        return;
      }
      if (pathname === '/request-trace.json' && request.method === 'GET') {
        json(response, 200, trace);
        return;
      }
      if (pathname === '/filter-values-trace.json' && request.method === 'GET') {
        json(response, 200, filterValuesTrace);
        return;
      }
      if (pathname === '/api/filter-values' && request.method === 'POST') {
        const payload = await readRequest(request) as { field?: string; filterModel?: QueryRequest['filterModel'] };
        if (!payload || typeof payload.field !== 'string' || !config.filterValueFields.includes(payload.field)
            || !payload.filterModel || typeof payload.filterModel !== 'object' || Array.isArray(payload.filterModel)) {
          json(response, 400, { error: 'Invalid Set Filter values request' });
          return;
        }
        if (ssrmBackend && !scrollScenario) {
          const forwarded = await forward('filter-values', payload);
          filterValuesTrace.push({ request: payload, response: forwarded.body });
          json(response, forwarded.status, forwarded.body);
          return;
        }
        const result = { values: distinctFilterValues(activeFixture.rows, payload.field, payload.filterModel) };
        filterValuesTrace.push({ request: payload, response: result });
        json(response, 200, result);
        return;
      }
      if (pathname === '/api/rows' && request.method === 'POST') {
        const payload = await readRequest(request) as QueryRequest;
        if (!Number.isInteger(payload.startRow) || !Number.isInteger(payload.endRow)
            || payload.startRow < 0 || payload.endRow < payload.startRow
            || !Array.isArray(payload.rowGroupCols) || !Array.isArray(payload.groupKeys)
            || !Array.isArray(payload.pivotCols) || !Array.isArray(payload.valueCols)) {
          json(response, 400, { error: 'Invalid SSRM request' });
          return;
        }
        if (request.headers['x-reference-test-fault'] === 'once') {
          trace.push({ at: new Date().toISOString(), request: payload, error: 'SSRM request failed: 503' });
          response.writeHead(503, {
            'content-type': 'application/json; charset=utf-8',
            'cache-control': 'no-store',
            'x-reference-test-fault': 'once',
          });
          response.end(JSON.stringify({ error: 'Data request unavailable' }));
          return;
        }
        if (ssrmBackend && !scrollScenario) {
          const forwarded = await forward('rows', payload);
          trace.push({ at: new Date().toISOString(), request: payload, response: forwarded.body });
          json(response, forwarded.status, forwarded.body);
          return;
        }
        const result = queryRows(activeFixture.rows, payload, { descendingPivotKeys: scrollScenario });
        trace.push({ at: new Date().toISOString(), request: payload, response: result });
        json(response, 200, result);
        return;
      }
      fallback(request, response);
    })().catch(() => json(response, 400, { error: 'Invalid local reference request' }));
  };
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const port = Number(process.env.REFERENCE_PORT || 4179);
  const production = process.env.NODE_ENV === 'production';
  const vite = production ? undefined : await createViteServer({
    configFile: join(appRoot, 'vite.config.ts'),
    root: appRoot,
    // REFERENCE_HMR_PORT: this server's own HMR WebSocket port, so two servers (certification) never race for
    // Vite's default one; the page's client connects to it either way.
    server: {
      middlewareMode: true,
      ...(process.env.REFERENCE_HMR_PORT ? { hmr: { port: Number(process.env.REFERENCE_HMR_PORT) } } : {}),
    },
    appType: 'spa',
  });
  const handler = createReferenceHandler(vite ? (request, response) => vite.middlewares(request, response) : staticFallback);
  createServer(handler).listen(port, '127.0.0.1', () => {
    process.stdout.write(`AG Grid SSRM local reference: http://127.0.0.1:${port}\n`);
  });
}
