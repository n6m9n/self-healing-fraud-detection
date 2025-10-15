import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    // Dev-only: the container serves the built bundle from FastAPI itself
    proxy: { "/api": "http://localhost:8000" },
  },
});
