# --- Stage 1: Fast Cached Build ---
FROM node:20-alpine AS build
WORKDIR /app
COPY package.json ./
RUN npm install
COPY . .
RUN npm run build

# --- Stage 2: Tiny Production Runtime ---
FROM nginx:alpine
# Copy our custom configuration file
COPY nginx.conf /etc/nginx/conf.d/default.conf
# Copy built static assets
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
CMD ["nginx", "-g", "daemon off;"]
