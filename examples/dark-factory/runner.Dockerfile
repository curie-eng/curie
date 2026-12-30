# Layers this bundle's repository toolchains onto the platform runner.
# The base is a build argument, never a tag written in this file. The platform
# image already supplies Python 3.13 and Node 22. External images resolve for
# the target platform, so their binaries match both amd64 and arm64 builds.
ARG CURIE_RUNNER_IMAGE
FROM ${CURIE_RUNNER_IMAGE}

USER root
# Copy exact multiarch releases without adding another base image. Rust's
# installed toolchain is readable from the immutable root filesystem; Cargo's
# registry and git cache live under the writable home mount at runtime.
COPY --from=ghcr.io/astral-sh/uv:0.10.7@sha256:edd1fd89f3e5b005814cc8f777610445d7b7e3ed05361f9ddfae67bebfe8456a /uv /uvx /usr/local/bin/
COPY --from=rust:1.95.0-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 /usr/local/cargo /usr/local/cargo
COPY --from=rust:1.95.0-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 /usr/local/rustup /usr/local/rustup
# Cargo.lock includes aws-lc-sys and ring, which compile native code.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
RUN npm install -g --ignore-scripts pnpm@9.15.9
# pnpm 9.15.9 is the last 9.x release. Its dist/node_modules directory is the
# dependency tree of the node-gyp 10.3.1 it runs, and carries tar 6.2.1 and
# cross-spawn 7.0.6, both flagged with fixes only in later releases. tar is
# fixed only in 8.x, which no longer returns the Node stream that node-gyp 10
# pipes its header download into, so tar cannot be swapped alone. Keep pnpm on
# the major the repositories pin, and swap node-gyp for a release written for
# tar 8 and cross-spawn for its patched release. Both are installed with
# `npm ci` from the committed lockfiles under pnpm-overlay/ so every transitive
# version and its integrity hash is fixed, and each carries its dependencies in
# a nested node_modules. Only node-gyp 10 used the top-level tar, so that copy
# is removed. The build fails if any node-gyp, tar or cross-spawn under pnpm is
# not the pinned release, or the replacements stop loading and running.
#
# Known residue: pnpm's own dist/pnpm.cjs bundle inlines tar 6.2.1 (through
# its yarn archive helper) and cross-spawn 7.0.6 as source, so no package
# manifest names them and a scanner cannot see them. They cannot be replaced
# without editing the bundle; only a pnpm 11 or newer layer removes them. The
# cross-spawn advisory is limited to Windows cmd.exe batch files.
COPY pnpm-overlay /tmp/pnpm-overlay
RUN set -eu; \
    deps=/usr/local/lib/node_modules/pnpm/dist/node_modules; \
    for pkg in node-gyp cross-spawn; do \
        npm ci --prefix "/tmp/pnpm-overlay/${pkg}" --ignore-scripts --omit=dev --no-audit --no-fund; \
        modules="/tmp/pnpm-overlay/${pkg}/node_modules"; \
        rm -rf "${deps}/${pkg}"; \
        mv "${modules}/${pkg}" "${deps}/${pkg}"; \
        mkdir "${deps}/${pkg}/node_modules"; \
        for dep in "${modules}"/*; do \
            mv "${dep}" "${deps}/${pkg}/node_modules/"; \
        done; \
    done; \
    rm -rf "${deps}/tar" /tmp/pnpm-overlay; \
    node -e 'const fs=require("fs"),cp=require("path"),root=process.argv[1],want={"node-gyp":"13.2.0",tar:"8.2.3","cross-spawn":"7.1.1"};let seen={};const walk=d=>{for(const e of fs.readdirSync(d,{withFileTypes:true})){const f=cp.join(d,e.name);if(e.isDirectory()&&!e.isSymbolicLink())walk(f);else if(e.name==="package.json"){const own=Object.hasOwn(want,cp.basename(d));let j;try{j=JSON.parse(fs.readFileSync(f))}catch(x){if(own){console.error("unreadable",f);process.exit(1)}continue}if(Object.hasOwn(want,j.name)){seen[j.name]=(seen[j.name]||0)+1;if(j.version!==want[j.name]){console.error("unpatched",j.name,j.version,f);process.exit(1)}}}}};walk(root);if(!Object.keys(want).every(n=>seen[n])){console.error("overlay missing",seen);process.exit(1)}const d=root+"/dist/node_modules";const c=require(d+"/cross-spawn");const r=c.sync(process.execPath,["-p","40+2"],{encoding:"utf8"});if(r.status!==0||r.stdout.trim()!=="42")process.exit(1)' /usr/local/lib/node_modules/pnpm; \
    node "${deps}/node-gyp/bin/node-gyp.js" --version; \
    pnpm --version
# Prove the overlay by using it: pnpm compiles a tiny Node-API addon with the
# node-gyp it ships. node-gyp downloads and unpacks the headers of this image's
# exact Node release, so a tar it cannot drive fails the build here. HOME points
# at the scratch directory and Python writes no bytecode, so the step leaves no
# header cache, pnpm store or __pycache__ in the layer.
RUN set -eu; \
    smoke="$(mktemp -d)"; \
    cd "${smoke}"; \
    printf '%s\n' '{"name":"node-gyp-smoke","version":"0.0.0","private":true}' > package.json; \
    printf '%s\n' '{"targets":[{"target_name":"smoke","sources":["smoke.c"]}]}' > binding.gyp; \
    printf '%s\n' '#include <node_api.h>' \
        'NAPI_MODULE_INIT() { napi_value v; napi_create_int32(env, 42, &v); return v; }' > smoke.c; \
    HOME="${smoke}" PYTHONDONTWRITEBYTECODE=1 pnpm install; \
    test "$(node -p 'require("./build/Release/smoke.node")')" = 42; \
    cd /; \
    rm -rf "${smoke}"
ENV RUSTUP_HOME=/usr/local/rustup
ENV CARGO_HOME=${HOME}/.cargo
ENV UV_CACHE_DIR=${HOME}/.cache/uv
ENV PNPM_HOME=${HOME}/.local/share/pnpm
ENV PATH="/usr/local/cargo/bin:${PATH}"
RUN rustup component add rustfmt clippy
RUN set -eu; \
    version=0.9.146; \
    case "$(dpkg --print-architecture)" in \
        amd64) target=x86_64-unknown-linux-gnu; sha256=682c21b777c333e96fd532e114d3a5a894e0729ab88d94c0a9f20f8419695428 ;; \
        arm64) target=aarch64-unknown-linux-gnu; sha256=b2e33d7c72de7ade0ff7b3a948ac37516b24f8a836b7a8870c1f634a94be9de9 ;; \
        *) echo "unsupported cargo-nextest architecture" >&2; exit 1 ;; \
    esac; \
    curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 --retry-delay 2 --retry-all-errors "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${version}/cargo-nextest-${version}-${target}.tar.gz" -o /tmp/cargo-nextest.tar.gz; \
    echo "${sha256}  /tmp/cargo-nextest.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/cargo-nextest.tar.gz -C /usr/local/cargo/bin cargo-nextest; \
    rm /tmp/cargo-nextest.tar.gz
# Official Helm archives. The newest 3.x release whose Go toolchain and
# dependencies carry no fixable Critical advisories (3.16.4, the pin the CLI
# chart-consumer CI uses, was built with Go 1.22.7 and grpc 1.65.0).
# Checksums are the published .sha256sum values, verified against the bytes.
RUN set -eu; \
    version=3.22.1; \
    arch="$(dpkg --print-architecture)"; \
    case "${arch}" in \
        amd64) sha256=896cf63684a42a723d61c980369d6e588330927deb13676ca0d85006dd6da0ea ;; \
        arm64) sha256=4c29e286b279d170fa048ddfc3e4e83dcd069ca9c52102766ba672d7149e694d ;; \
        *) echo "unsupported helm architecture: ${arch}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 --retry-delay 2 --retry-all-errors "https://get.helm.sh/helm-v${version}-linux-${arch}.tar.gz" -o /tmp/helm.tar.gz; \
    echo "${sha256}  /tmp/helm.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/helm.tar.gz -C /tmp "linux-${arch}/helm"; \
    install -m 0755 "/tmp/linux-${arch}/helm" /usr/local/bin/helm; \
    rm -rf /tmp/helm.tar.gz "/tmp/linux-${arch}"
# Playwright Chromium for UI E2E checks under the read-only rootfs. Stored
# outside ${HOME} because the sandbox mounts an emptyDir over the home
# directory. Pinned to the Playwright versions on the active release branches
# (next: 1.66.0, main: 1.66.1) so both target bases launch matching Chromium
# binaries.
ENV PLAYWRIGHT_BROWSERS_PATH=/usr/local/share/ms-playwright
RUN set -eu; \
    mkdir -p "${PLAYWRIGHT_BROWSERS_PATH}"; \
    npx --yes playwright-core@1.66.0 install-deps chromium; \
    npx --yes playwright-core@1.66.1 install-deps chromium; \
    npx --yes playwright-core@1.66.0 install chromium; \
    npx --yes playwright-core@1.66.1 install chromium; \
    chmod -R a+rX "${PLAYWRIGHT_BROWSERS_PATH}"; \
    rm -rf /root/.npm /var/lib/apt/lists/*
USER 1000:1000
