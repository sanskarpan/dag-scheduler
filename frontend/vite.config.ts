import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

const proxy = {
  '/api': 'http://localhost:8080',
  '/ws': { target: 'ws://localhost:8080', ws: true },
  '/healthz': 'http://localhost:8080',
  '/readyz': 'http://localhost:8080',
};

export default defineConfig({
  plugins: [tailwindcss(), react()],
  server: {
    port: 5173,
    proxy,
  },
  preview: {
    port: 5173,
    proxy,
  },
})
