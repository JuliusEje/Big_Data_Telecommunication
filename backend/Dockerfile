FROM node:22-alpine AS base
WORKDIR /app
COPY package*.json ./

# --- dev: hot reload, all deps; source is bind-mounted by compose ---
FROM base AS dev
RUN npm install
COPY . .
CMD ["npm", "run", "dev"]

# --- prod: only runtime deps, non-root ---
FROM base AS prod
ENV NODE_ENV=production
RUN npm install --omit=dev && npm cache clean --force
COPY . .
USER node
CMD ["node", "src/index.js"]
