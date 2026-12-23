FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY --chown=node:node . .

USER node

EXPOSE 10000

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||10000)+'/health').then(r=>r.ok?r.json():Promise.reject()).then(d=>{if(!d.kafkaConnected)process.exit(1)}).catch(()=>process.exit(1))"

CMD ["node", "index.js"]
