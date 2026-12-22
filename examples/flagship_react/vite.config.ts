import { fileURLToPath } from 'node:url';
import { existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { defineConfig } from 'vite';

const root = dirname(fileURLToPath(import.meta.url));
const packageRoot = resolve(root, '../../serverside_pivot');
// In a clone, use the package built in this repository. An installed copy wins,
// so release checks still test the packed package.
const usesInstalledPackage = existsSync(resolve(root, 'node_modules/serverside_pivot/package.json'));
const repositoryPackage = {
    alias: {
        'serverside_pivot/react': resolve(packageRoot, 'dist/react/index.mjs'),
        'react-dom': resolve(packageRoot, 'node_modules/react-dom'),
        react: resolve(packageRoot, 'node_modules/react'),
    },
};
const runtimeUpstream = process.env.PIVOT_RUNTIME_UPSTREAM || 'http://127.0.0.1:8765';

export default defineConfig({
    root,
    resolve: usesInstalledPackage ? {} : repositoryPackage,
    server: {
        fs: { allow: [root, packageRoot] },
        port: 5174,
        strictPort: true,
        proxy: {
            '/v1': {
                target: runtimeUpstream,
                changeOrigin: true,
            },
        },
    },
    preview: {
        port: 5174,
        strictPort: true,
        proxy: {
            '/v1': {
                target: runtimeUpstream,
                changeOrigin: true,
            },
        },
    },
    build: {
        outDir: 'dist',
        emptyOutDir: true,
    },
});
