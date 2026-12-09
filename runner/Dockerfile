# Curie runner image. Productizes prototypes/runner/Dockerfile (PT-E) into the
# full ACI v0.1 runner.
#
# BUILD FROM THE REPO ROOT, not from runner/, because the runner compiles against
# the frozen workspace packages (packages/aci-protocol, packages/plugin-format)
# and shared telemetry packages (packages/telemetry and telemetry-schema):
#
#   docker build -f runner/Dockerfile -t curie-runner .
#
# The claude-agent-sdk supplies and drives its bundled platform `claude`
# executable. The image carries Node and npm so a bundle layer can install its
# own pinned stdio MCP server. The platform image blesses none. With
# CURIE_FAKE_MODEL=1 the container answers synthetic events offline (no CLI or
# model call), which is how the container smoke round trips without a credential.
# The frozen workspace packages require the Python base below.
# Node comes from the official image rather than NodeSource's apt repo. That
# repo's setup script (`deb.nodesource.com/setup_22.x`) started returning 403 to
# everyone on 2026-07-27, which broke every runner-image build repo-wide: curl
# failed, nodejs never installed, and the next line died with `npm: not found`.
# Copying from the official image removes the third-party apt repo from the build
# path entirely, pins the version by tag plus digest so a rebuild at this commit
# is the same image (#2320), and is architecture-correct by construction (Docker
# resolves the matching platform from the multi-arch index, so an arm64 dev box
# and an amd64 CI runner both work -- a hardcoded tarball URL would not).
# Floating tags would still pick up upstream OS security patches without a
# commit; Dependabot's docker ecosystem raises those base moves as PRs instead.
FROM node:22.23.5-bookworm-slim@sha256:be979e5523c76fa4d5ca4ebd3099078f220aa47ec39c48ad5b5df9314debd6eb AS node
# The npm bundled in the Node image carries a vulnerable cross-spawn; npm 12 no
# longer bundles it and supports Node 22. Pin the exact npm version.
RUN npm install -g npm@12.2.3 --no-audit --no-fund \
    && ! find /usr/local/lib/node_modules -type d -name cross-spawn | grep -q .

FROM python:3.13.18-slim-bookworm@sha256:f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3

# Only the Node bits, never all of /usr/local: the python base keeps its own
# interpreter there, so a blanket copy would clobber it.
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules

RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
    && apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Registry dependency layer: the lockfile plus the pin exporter, and nothing
# else, so this ~322 MB install (claude_agent_sdk dominates) is invalidated
# only by a lock or exporter change -- never by a runner/src edit.
# export_dependency_pins.py remains the pin source (#1436 is pin correctness,
# not layer placement). --no-deps keeps the closure on those exact pins;
# local workspace projects are installed by path after the source copy so
# they resolve to the copied trees, not same-named PyPI distributions.
#
# Hash-checked (#3843): the exporter emits every sha256 uv.lock records for each
# package, and pip runs under --require-hashes, so it refuses any artifact whose
# hash is not in uv.lock. pip itself comes from a hashed, pinned requirements
# file instead of an unhashed --upgrade.
COPY uv.lock ./uv.lock
COPY runner/export_dependency_pins.py ./runner/export_dependency_pins.py
COPY runner/pip-requirements.txt ./runner/pip-requirements.txt
RUN python3 -m venv /app/.venv \
    && /app/.venv/bin/pip install --no-cache-dir --require-hashes -r runner/pip-requirements.txt
RUN python3 runner/export_dependency_pins.py < uv.lock > /tmp/runner-dependency-pins.txt \
    && /app/.venv/bin/pip install --no-cache-dir --require-hashes --no-deps -r /tmp/runner-dependency-pins.txt

# Same-uid peers cannot read a locked process environ. exec clears that lock.
# Compiled ahead of the package and runner source copies so Python-only edits
# reuse this cached layer instead of reinstalling gcc on every build.
COPY runner/src/curie_runner/proc_dumpable.c /tmp/proc_dumpable.c
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && mkdir -p /usr/local/lib/curie \
    && gcc -shared -fPIC -O2 \
        -o /usr/local/lib/curie/libproc_dumpable.so \
        /tmp/proc_dumpable.c \
    && rm -f /tmp/proc_dumpable.c \
    && apt-get purge -y gcc libc6-dev \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*
ENV CURIE_PROC_DUMPABLE_PRELOAD=/usr/local/lib/curie/libproc_dumpable.so

COPY packages/aci-protocol ./packages/aci-protocol
COPY packages/curie-internal ./packages/curie-internal
COPY packages/plugin-format ./packages/plugin-format
COPY packages/telemetry ./packages/telemetry
COPY packages/telemetry-schema ./packages/telemetry-schema
COPY runner ./runner
RUN /app/.venv/bin/pip install --no-cache-dir --no-deps \
        ./packages/aci-protocol \
        ./packages/curie-internal \
        ./packages/plugin-format \
        ./packages/telemetry \
        ./packages/telemetry-schema \
    && /app/.venv/bin/pip install --no-cache-dir --no-deps ./runner

# Run as a non-root user. The claude-agent-sdk spawns
# `claude --dangerously-skip-permissions` (permission_mode=bypassPermissions),
# and Claude Code refuses that flag under uid 0 ("cannot be used with root/sudo
# privileges"), so a root image fails every real-model boot. uid:gid 1000:1000
# matches the A2 chart hardening (runAsUser/runAsGroup/fsGroup 1000) and HOME is
# /home/runner (one of the chart's writablePaths). The venv contains the SDK and
# its bundled runtime in root owned, world readable paths, so uid 1000 imports
# the dependencies and executes the CLI without owning them. HOME is the only
# writable path the runtime needs; under the A2 read-only rootfs the chart mounts
# emptyDirs at /tmp and /home/runner, and nothing here writes elsewhere.
RUN groupadd --gid 1000 runner \
    && useradd --uid 1000 --gid 1000 --home-dir /home/runner --create-home --shell /usr/sbin/nologin runner \
    && chown -R 1000:1000 /home/runner
ENV HOME=/home/runner

ENV PATH="/app/.venv/bin:$PATH"
ENV CURIE_RUNNER_PORT=8080
EXPOSE 8080

# Runtime pip defaults (#2614). Copied after the image's own pip installs so a
# flaky registry during the build still gets pip's default retries. Workspace
# venvs created at runtime read this site-wide file.
COPY runner/pip.conf /etc/pip.conf

USER 1000:1000
CMD ["python", "-m", "curie_runner"]
