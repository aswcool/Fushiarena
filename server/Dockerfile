# 푸시 아레나 온라인 — Dockerfile
# 빌드 컨텍스트는 이 server 폴더의 부모(패키지 루트)입니다.
#   docker build -f server/Dockerfile -t push-arena-online .
#   docker run -p 3000:3000 -e ADMIN_TOKEN=변경할토큰 push-arena-online
FROM node:20-alpine

WORKDIR /app

# 의존성 먼저 설치 (레이어 캐시)
COPY server/package.json ./server/package.json
RUN cd server && npm install --omit=dev

# 서버 + 정적 파일(public/index.html)
COPY server/ ./
COPY public/ ./public/

ENV NODE_ENV=production
ENV PORT=3000
EXPOSE 3000

# 데이터(피드백/랭킹 JSON)는 영속 볼륨을 붙이려면: -v push_arena_data:/app/server/data
VOLUME ["/app/server/data"]

CMD ["node", "server.js"]
