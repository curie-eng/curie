# syntax=docker/dockerfile:1
# Curie UI image: static Vite build served by non-root nginx.
#
# BUILD FROM THE REPO ROOT, not from apps/ui/, because the UI reads the shared
# wording vector (tests/vectors/user-action-wording.json), which lives outside
# apps/ui. The repo layout is replicated in the build stage so that relative path
# resolves:
#
#   docker build -f apps/ui/Dockerfile -t curie-ui .
#
# apps/ui/Dockerfile.dockerignore (BuildKit honors <dockerfile>.dockerignore over
# the context-root one) trims the root context to the UI plus that vector. The
# API types (src/api/generated.ts) are committed; nothing is generated here.
FROM node:22.23.5-slim@sha256:be979e5523c76fa4d5ca4ebd3099078f220aa47ec39c48ad5b5df9314debd6eb AS build
WORKDIR /app
# Pin pnpm explicitly: package.json has no packageManager field, so corepack
# would otherwise pull whatever pnpm is latest. pnpm 10+ turns a dependency with
# an unapproved build script (esbuild, which vite needs) into a hard install
# failure; pnpm 9 runs those scripts by default and reads this lockfile
# (lockfileVersion 9.0) unchanged, so the build is reproducible without an
# approve-builds step or a package.json edit.
RUN corepack enable && corepack prepare pnpm@9.15.9 --activate
# Install deps first (own cache layer) from the UI's self-contained lockfile.
COPY apps/ui/package.json apps/ui/pnpm-lock.yaml ./apps/ui/
WORKDIR /app/apps/ui
RUN pnpm install --frozen-lockfile
# The shared wording and enrollment token vectors, then the UI sources. All
# land at their repo-relative paths so `../../tests/...` resolves from apps/ui.
WORKDIR /app
COPY tests/vectors/user-action-wording.json ./tests/vectors/user-action-wording.json
COPY tests/vectors/personal-enrollment-token.json ./tests/vectors/personal-enrollment-token.json
COPY apps/ui ./apps/ui
WORKDIR /app/apps/ui
RUN pnpm build

FROM nginxinc/nginx-unprivileged:1.31.7-alpine3.24@sha256:b5047b9b76845eac124358373c6852377c52e4b05834a47647e955dd91cb8f1e
# The pinned base still ships a brotli-libs build with a fixed Critical in the Alpine
# repo; take the patched package until a base tag carries it, then drop this step.
USER root
RUN apk upgrade --no-cache brotli-libs
USER 101
# Only CURIE_API_TARGET is substituted; nginx's own $vars are left intact.
ENV CURIE_API_TARGET=http://curie-api:8000 \
    NGINX_ENVSUBST_FILTER=CURIE_API_TARGET
COPY --from=build /app/apps/ui/dist /usr/share/nginx/html
COPY <<'EOF' /etc/nginx/templates/default.conf.template
server {
    listen 8080;
    server_name _;
    root /usr/share/nginx/html;
    index index.html;

    # Compress static text payloads. The landing JS chunk is render-blocking
    # for the SPA, so shrinking it on the wire is worth the CPU. text/html is
    # always gzipped by nginx and cannot be listed here.
    gzip on;
    gzip_vary on;
    gzip_comp_level 6;
    gzip_min_length 1024;
    gzip_types application/javascript text/javascript text/css application/json image/svg+xml;

    # Internal worker routes are never exposed through the browser-facing
    # reverse proxy, even when a client knows their path.
    location = /api/v1/internal {
        return 404;
    }
    location ^~ /api/v1/internal/ {
        return 404;
    }

    # These URLs carry account capabilities or OIDC codes/state. Both access
    # and upstream-error logs otherwise include the raw request URI, including
    # when the API is unavailable and cannot set its own privacy headers.
    location ^~ /api/identity/connect/ {
        access_log off;
        error_log /dev/null;
        add_header Cache-Control "private, no-store" always;
        # no-referrer makes the confirm POST send Origin null. strict-origin
        # keeps that Origin and still omits the token path from Referer.
        add_header Referrer-Policy "strict-origin" always;
        proxy_hide_header Referrer-Policy;
        gzip off;
        proxy_pass ${CURIE_API_TARGET}/identity/connect/;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
    # The POST is an exact match. The callback keeps the trailing slash so a
    # sibling path such as /api/identity/me/github-link-extra stays on the
    # normal /api/ location and is logged.
    location = /api/identity/me/github-link {
        access_log off;
        error_log /dev/null;
        add_header Cache-Control "private, no-store" always;
        add_header Referrer-Policy "no-referrer" always;
        gzip off;
        proxy_pass ${CURIE_API_TARGET}/identity/me/github-link;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
    location ^~ /api/identity/me/github-link/ {
        access_log off;
        error_log /dev/null;
        add_header Cache-Control "private, no-store" always;
        add_header Referrer-Policy "no-referrer" always;
        gzip off;
        proxy_pass ${CURIE_API_TARGET}/identity/me/github-link/;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
    location = /api/console/oidc/callback {
        access_log off;
        error_log /dev/null;
        add_header Cache-Control "private, no-store" always;
        add_header Referrer-Policy "no-referrer" always;
        gzip off;
        proxy_pass ${CURIE_API_TARGET}/console/oidc/callback;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    # Reverse-proxy operator API calls, stripping the /api prefix.
    location /api/ {
        # gzip is on at server scope and application/json is in gzip_types,
        # so proxied API responses would otherwise get compressed here.
        # gzip off keeps them byte-identical to what the upstream sent.
        # Buffering is left at its default on purpose; streaming behavior
        # is unchanged from before this commit.
        gzip off;
        proxy_pass ${CURIE_API_TARGET}/;
        # $host drops the port. The console origin check compares host and
        # port, so a console on :28080 would reject its own cookie. $http_host
        # is the browser Host header, port included.
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    # Vite emits content-hashed filenames for build assets, so a new build is
    # a new URL and these can be cached for a year without ever going stale.
    location ^~ /assets/ {
        add_header Cache-Control "public, max-age=31536000, immutable";
        # A missing hashed asset must 404, not fall through to index.html and
        # get cached for a year as an HTML body.
        try_files $uri =404;
    }

    # SPA fallback.
    location / {
        # index.html is the pointer at the hashed assets, so a redeploy is
        # only picked up if it is revalidated on every request.
        add_header Cache-Control "no-cache" always;
        try_files $uri $uri/ /index.html;
    }
}
EOF
EXPOSE 8080
