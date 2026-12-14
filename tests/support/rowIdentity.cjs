// Load the real TypeScript codec for JS-only hook test harnesses.
const fs = require('node:fs');
const path = require('node:path');
const {createRequire} = require('node:module');
const frontend = path.resolve(__dirname, '../../serverside_pivot');
const localRequire = createRequire(path.join(process.env.PIVOT_FRONTEND_TEST_DEPENDENCIES || frontend, 'package.json'));
const filename = path.join(frontend, 'src/lib/runtime/rowIdentity.ts');
const {code} = localRequire('@babel/core').transformSync(fs.readFileSync(filename, 'utf8'), {
    filename,
    presets: [
        [localRequire('@babel/preset-env'), {targets: {node: 'current'}, modules: 'commonjs'}],
        localRequire('@babel/preset-typescript'),
    ],
});
new Function('module', 'exports', code)(module, module.exports);
