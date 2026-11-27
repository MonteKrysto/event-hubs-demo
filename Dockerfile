FROM node:24-bookworm-slim AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.server.json ./
COPY scripts ./scripts
RUN npm ci --no-audit --no-fund
COPY src ./src
COPY web ./web
RUN npm run build

FROM node:24-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
COPY scripts ./scripts
RUN npm ci --omit=dev --no-audit --no-fund
COPY --from=build /app/dist ./dist
COPY db ./db
COPY schemas ./schemas
COPY fixtures ./fixtures
COPY tests ./tests
COPY web/src/learning.ts web/src/types.ts ./web/src/
USER node
ENTRYPOINT ["node", "--enable-source-maps", "dist/server/apps/cli.js"]
CMD ["--help"]
