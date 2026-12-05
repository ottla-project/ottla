import { defineConfig } from 'vite';
import solid from '@solidjs/vite-plugin';

export default defineConfig({
  // Relative asset URLs: the server's <base> decides where they are.
  base: './',
  plugins: [solid()],
  server: { proxy: { '/api': 'http://127.0.0.1:8080' } },
});
