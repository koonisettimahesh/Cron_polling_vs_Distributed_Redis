# Stage 1: Build TypeScript code
FROM node:22-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src/ ./src/
RUN npm run build

# Stage 2: Clean execution image
FROM node:22-alpine
WORKDIR /app
COPY package*.json ./
RUN npm ci --only=production
COPY --from=builder /app/dist ./dist

# Create output folder for mount configuration if needed
RUN mkdir -p /app/output

EXPOSE 3000
CMD ["node", "dist/api.js"]
