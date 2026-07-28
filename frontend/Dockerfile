# ─────────────────────────────────────────────
#  Frontend Dockerfile — Multi-Stage Build
#  Stage 1: Node builds the Vite production bundle
#  Stage 2: Nginx serves the static files and
#           reverse-proxies /api and /ws to the backend
# ─────────────────────────────────────────────

# ── Stage 1: Build ────────────────────────────
FROM node:20-alpine AS builder

WORKDIR /app

# Cache node_modules layer separately from source
COPY package.json package-lock.json ./
RUN npm ci --silent

COPY . .
RUN npm run build        # outputs to /app/dist

# ── Stage 2: Serve ────────────────────────────
FROM nginx:1.27-alpine

# Remove default nginx config
RUN rm /etc/nginx/conf.d/default.conf

# Copy our custom nginx config
COPY nginx.conf /etc/nginx/conf.d/telemetry.conf

# Copy built assets from Stage 1
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
