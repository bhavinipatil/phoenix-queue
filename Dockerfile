# Phoenix Queue — container image for the queue service.
#
# Alpine keeps the image small; procps is installed because the process_scan job
# runs a real `ps`, and busybox's version does not support the -eo format flags.
FROM node:22-alpine

RUN apk add --no-cache procps

WORKDIR /app

# Dependencies first so this layer is cached when only source changes.
COPY package*.json ./
RUN npm install --omit=dev --no-audit --no-fund

COPY src ./src
COPY mock ./mock
COPY public ./public
COPY bench ./bench
COPY test ./test

# Job records and the learned policy live here; mount a volume to keep them.
RUN mkdir -p /app/data
ENV DATA_DIR=/app/data
ENV PORT=3000
ENV NODE_ENV=production

EXPOSE 3000

# Reports unhealthy if the HTTP surface stops answering.
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||3000)+'/api/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "src/server.js"]
