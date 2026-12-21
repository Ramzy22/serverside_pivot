// Run the actual JS/TS module graph, with a separate React instance per hook harness.
const fs = require('node:fs');
const path = require('node:path');
const { createRequire } = require('node:module');
const frontend = path.resolve(__dirname, '../../serverside_pivot');
const localRequire = createRequire(path.join(process.env.PIVOT_FRONTEND_TEST_DEPENDENCIES || frontend, 'package.json'));
const babel = localRequire('@babel/core');
const compiled = new Map();

function createSourceLoader(react = localRequire('react')) {
    const cache = new Map();
    function load(base) {
        const filename = ['', '.js', '.jsx', '.ts', '.tsx', '/index.js', '/index.ts']
            .map(ext => base + ext).find(file => fs.existsSync(file) && fs.statSync(file).isFile());
        if (!filename) throw new Error('Missing frontend source ' + base);
        if (cache.has(filename)) return cache.get(filename).exports;
        const mod = {exports: {}};
        cache.set(filename, mod);
        if (!compiled.has(filename)) {
            const {code} = babel.transformSync(fs.readFileSync(filename, 'utf8'), {
                filename,
                presets: [
                    [localRequire('@babel/preset-env'), {targets: {node: 'current'}, modules: 'commonjs'}],
                    localRequire('@babel/preset-react'), localRequire('@babel/preset-typescript'),
                ],
            });
            compiled.set(filename, new Function('module', 'exports', 'require', code));
        }
        compiled.get(filename)(mod, mod.exports, request => {
            if (request === 'react') return react;
            return request.startsWith('.') ? load(path.resolve(path.dirname(filename), request)) : localRequire(request);
        });
        return mod.exports;
    }
    return load;
}
module.exports = { createSourceLoader };
