FROM node:22-alpine AS base
WORKDIR /app
COPY package*.json ./

# --- dev: Vite dev server with HMR; source is bind-mounted by compose ---
FROM base AS dev
RUN npm install
COPY . .
EXPOSE 5173
CMD ["npm", "run", "dev"]

# --- build static assets ---
FROM base AS build
RUN npm install
COPY . .
RUN npm run build

# --- prod: nginx serves the build and proxies /api to the backend ---
FROM nginx:1.27-alpine AS prod
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
