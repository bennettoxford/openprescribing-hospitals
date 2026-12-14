import { defineConfig } from 'vite'
import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'
import path from 'path'
// https://vitejs.dev/config/
export default defineConfig({
  plugins: [
    tailwindcss(),
    svelte({
      compilerOptions: {
        customElement: true
      },
      emitCss: true
    }),
  ],
  base: "/static/",
  build: {
    manifest: true,
    outDir: "assets/dist",
    emptyOutDir: true,
    rollupOptions: {
      input: {
        'main': path.resolve(import.meta.dirname, "src/main.js"),
        'analyse': "./src/components/analyse/Analyse.svelte",
        'product-search-box': "./src/components/common/ProductSearch.svelte",
        'organisation-search': "./src/components/common/OrganisationSearch.svelte",
        'organisation-search-filtered': "./src/components/common/OrganisationSearchFiltered.svelte",
        'totals-table': "./src/components/analyse/results/TotalsTable.svelte",
        'measure': "./src/components/measures/Measure.svelte",
        'measures-list': "./src/components/measures/MeasuresList.svelte",
        'measure-trusts-list': "./src/components/measures/MeasureTrustsList.svelte",
        'submission-history': "./src/components/dq/SubmissionHistory.svelte",
        'measure-products': "./src/components/measures/MeasureProducts.svelte",
        'chart': "./src/components/common/Chart.svelte",
        'product-details': "./src/components/dq/ProductDetails.svelte",
      },
    },
  },
  optimizeDeps: {
    include: [
      'highcharts',
      'highcharts/highcharts-more',
      'highcharts/modules/accessibility',
      'highcharts/modules/exporting',
      'highcharts/modules/export-data',
      'highcharts/modules/offline-exporting',
      'highcharts/modules/boost',
      'highcharts/modules/annotations'
    ]
  },
  resolve: {
    alias: {
      'highcharts': path.resolve(import.meta.dirname, 'node_modules/highcharts'),
      'highcharts/highcharts-more': path.resolve(import.meta.dirname, 'node_modules/highcharts/highcharts-more.js'),
      'highcharts/modules/accessibility': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/accessibility.js'),
      'highcharts/modules/exporting': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/exporting.js'),
      'highcharts/modules/export-data': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/export-data.js'),
      'highcharts/modules/offline-exporting': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/offline-exporting.js'),
      'highcharts/modules/boost': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/boost.js'),
      'highcharts/modules/annotations': path.resolve(import.meta.dirname, 'node_modules/highcharts/modules/annotations.js'),
    }
  },
  server: {
    host: "0.0.0.0",
    port: 5173,
    strictPort: true,
    origin: "http://localhost:5173",
    hmr: {
      host: "localhost",
      port: 5173,
    },
  },
  test: {
    include: ['src/tests/**/*.{test,spec}.{js,ts}']
  }
})
