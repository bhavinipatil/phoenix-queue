# Phoenix — the code execution platform in one container, with all three toolchains.
FROM node:22-alpine

# g++ for C++, python3 for Python, a JDK for Java. The judge finds them on PATH.
RUN apk add --no-cache g++ python3 openjdk17-jdk

WORKDIR /app

# Dependencies first so this layer is cached when only the source changes.
COPY package*.json ./
RUN npm ci --omit=dev --no-audit --no-fund

COPY src ./src
COPY public ./public
COPY problems ./problems
COPY examples ./examples

# Submissions, the job log and the learned policy live here; mount a volume to keep them.
RUN mkdir -p /app/data && chown -R node:node /app/data
ENV DATA_DIR=/app/data PORT=3000 NODE_ENV=production

# Submitted programs run as this unprivileged user, never as root.
USER node
EXPOSE 3000

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||3000)+'/api/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "src/server.js"]
