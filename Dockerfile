# syntax=docker/dockerfile:1

# Stage 1: Install all dependencies (including TypeScript toolchain)
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci

# Stage 2: Compile TypeScript source to dist/
FROM deps AS build
COPY tsconfig.json ./
COPY src ./src
RUN npm run build

# Stage 3: Install production-only dependencies
FROM node:22-alpine AS prod-deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

# Stage 4: Minimal non-root production runtime
FROM node:22-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app

COPY --chown=node:node --from=prod-deps /app/node_modules ./node_modules
COPY --chown=node:node --from=build /app/dist ./dist
COPY --chown=node:node package.json ./

USER node
EXPOSE 3000

CMD ["node", "dist/server.js"]
