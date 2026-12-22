import { defineConfig } from 'vite';

// One module that any page of the website can load. It mounts a pivot in every
// element with a data-playground attribute. Relative URLs, so it works under any path.
export default defineConfig({
    base: './',
    esbuild: { jsx: 'automatic' },
    build: {
        outDir: 'dist',
        chunkSizeWarningLimit: 4000,
        rollupOptions: {
            input: 'src/main.tsx',
            output: {
                entryFileNames: 'playground.js',
                chunkFileNames: 'chunks/[name]-[hash].js',
                assetFileNames: 'chunks/[name]-[hash][extname]',
            },
        },
    },
});
