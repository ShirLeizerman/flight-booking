import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// In development, /api is proxied to the Go server so the browser talks to one origin.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    strictPort: true,
    // 127.0.0.1, not localhost: the API listens on IPv4 loopback only.
    proxy: { '/api': 'http://127.0.0.1:8080' },
  },
})
