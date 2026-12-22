import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';
import { fileURLToPath, URL } from 'node:url';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src/lovable', import.meta.url)) },
  },
  server: {
    // Listen on all host interfaces so phones/tablets on the same LAN can open
    // the dashboard. The API itself remains loopback-only behind this proxy.
    host: '0.0.0.0',
    port: 5173,
    watch: { ignored: ['**/src-tauri/target/**', '**/.git/**'] },
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
        configure(proxy) {
          proxy.on('proxyReq', (outgoing, request) => {
            // Replace any caller-supplied header before forwarding through loopback.
            outgoing.setHeader('X-Dashboard-Peer', request.socket.remoteAddress || 'unknown');
          });
        },
      },
      '/dicom-web': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
      },
    },
  },
});
