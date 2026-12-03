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
# pnpm 9.15.9 is the last 9.x release and still bundles node-gyp's dependency
# tree with tar 6.2.1 and cross-spawn 7.0.6, both flagged Critical with fixes
# only in later releases. Keep pnpm on the major the repositories pin and swap
# those two packages for patched releases in place (tar 7 keeps the CommonJS
# extract/create API node-gyp calls). The build fails if either old copy
# survives or the replacements stop loading.
RUN set -eu; \
    deps=/usr/local/lib/node_modules/pnpm/dist/node_modules; \
    overlay="$(mktemp -d)"; \
    npm install --prefix "${overlay}" --ignore-scripts --no-audit --no-fund tar@7.5.24 cross-spawn@7.1.0; \
    rm -rf "${deps}/tar" "${deps}/cross-spawn"; \
    mv "${overlay}/node_modules/cross-spawn" "${deps}/cross-spawn"; \
    mv "${overlay}/node_modules/tar" "${deps}/tar"; \
    mkdir "${deps}/tar/node_modules"; \
    for dep in @isaacs chownr minipass minizlib yallist; do \
        mv "${overlay}/node_modules/${dep}" "${deps}/tar/node_modules/${dep}"; \
    done; \
    rm -rf "${overlay}"; \
    node -e 'const d=process.argv[1];const t=require(d+"/tar");const c=require(d+"/cross-spawn");if(typeof t.extract!=="function"||typeof t.create!=="function"||typeof c.sync!=="function")process.exit(1);if(require(d+"/tar/package.json").version!=="7.5.24"||require(d+"/cross-spawn/package.json").version!=="7.1.0")process.exit(1)' "${deps}"; \
    node "${deps}/node-gyp/bin/node-gyp.js" --version; \
    pnpm --version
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
    curl -fsSL "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${version}/cargo-nextest-${version}-${target}.tar.gz" -o /tmp/cargo-nextest.tar.gz; \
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
    curl -fsSL "https://get.helm.sh/helm-v${version}-linux-${arch}.tar.gz" -o /tmp/helm.tar.gz; \
    echo "${sha256}  /tmp/helm.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/helm.tar.gz -C /tmp "linux-${arch}/helm"; \
    install -m 0755 "/tmp/linux-${arch}/helm" /usr/local/bin/helm; \
    rm -rf /tmp/helm.tar.gz "/tmp/linux-${arch}"
USER 1000:1000
