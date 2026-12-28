# Vendored kubeconform schemas

Helm CI validates rendered chart manifests with kubeconform `-strict`.
kubeconform normally downloads each kind's JSON schema at run time from
`raw.githubusercontent.com/yannh/kubernetes-json-schema`. That made the
required `Chart (lint + template + kubeconform)` check depend on a
third-party host: on 2026-12-26 every download gave up after 3 attempts
and main went red. The schemas the chart actually renders are now vendored
here, so validation needs no network.

Layout:

1. `v1.29.0-standalone-strict/<kind>.json`: the 20 upstream schemas for the
   kinds this chart renders at `KUBE_VERSION` 1.29.0 (the full upstream set
   is 1078 files). Filenames follow kubeconform's default
   `{{ .ResourceKind }}{{ .KindSuffix }}` template, so CI passes this
   directory with `-schema-location` and validation strength is unchanged:
   `-strict`, the same Kubernetes version, and `-ignore-missing-schemas`
   exactly where it was before.
2. `SHA256SUMS`: integrity manifest, verified in CI with
   `sha256sum --check --strict`.
3. `NO-UPSTREAM-SCHEMA.txt`: kinds the chart renders that upstream does not
   publish for 1.29.0 (the Sandbox custom resources, and
   ValidatingAdmissionPolicy at `admissionregistration.k8s.io/v1`, which
   upstream only published from 1.30). These were already skipped by
   `-ignore-missing-schemas` when schemas were downloaded.
4. `check-coverage.py`: CI guard against drift. It renders every overlay,
   then fails if a rendered kind has neither a vendored schema nor an
   exemption, if an exemption goes stale, or if a vendored file is no
   longer rendered. Without it, a new core kind would be silently skipped.
5. `fetch-schemas.sh`: maintainer tool (never run in CI) that re-fetches
   the files from the pinned upstream commit and regenerates `SHA256SUMS`.

To bump the Kubernetes version: update `KUBE_VERSION` in
`.github/workflows/helm-ci.yaml`, re-derive the file list by rendering the
chart and probing `kubeconform -debug` per kind, update the script's file
list and `NO-UPSTREAM-SCHEMA.txt`, run `fetch-schemas.sh <version>`, and
confirm `check-coverage.py` passes. Provenance: upstream commit
`d1c4696e4196b30341bd6831f1eaead0585ce936` in `yannh/kubernetes-json-schema`
(see `fetch-schemas.sh`).
