import { defineConfig } from 'vite';

// base './': every asset URL is relative, so the build works under any path prefix
// (Condense serves the gateway at https://app.condense.io/<deployment-uuid>/).
export default defineConfig({
  base: './',
  build: {
    chunkSizeWarningLimit: 1200,
    rollupOptions: {
      output: {
        // The map stack is loaded lazily (dynamic import in main.ts) and split per library.
        manualChunks(id) {
          // The vite preload helper in a tiny chunk of its own: otherwise Rollup hoists it
          // into the deck.gl chunk and the entry would import the whole map stack eagerly.
          if (id.includes('vite/preload-helper') || id.includes('vite/modulepreload-polyfill')) return 'preload';
          if (!id.includes('node_modules')) return undefined;
          if (id.includes('maplibre-gl')) return 'maplibre';
          if (id.includes('h3-js')) return 'h3';
          if (id.includes('@deck.gl') || id.includes('@luma.gl') || id.includes('@loaders.gl') || id.includes('@math.gl') || id.includes('@probe.gl')) return 'deckgl';
          return undefined;
        },
      },
    },
  },
});
