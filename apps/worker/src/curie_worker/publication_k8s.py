"""Deterministic, secret-minimizing Kubernetes publication resources.

The patch is carried as ConfigMap ``binaryData`` and the short-lived push
credential lives only in a Secret volume.  Neither value appears in Job argv,
environment, labels, or logs.  Names are publication-id-derived so a worker
restart adopts the same resource set instead of starting a second push.

The Job only pushes (ADR 0197, "Two ports" item 6). It clones the origin the
API named, applies the approved patch as one marked commit, and pushes it with
a lease on the expected remote head. It calls no code host API: the worker asks
the API to check the stored pull request before the Job launches and to find
or open it after the push.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import hmac
import json
import posixpath
import re
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast, get_args
from urllib.parse import urlsplit

from aci_protocol import BootEnv
from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

if TYPE_CHECKING:
    from .publication_loop import PublicationJobObservation

MAX_PATCH_BYTES = 900_000
_AUTHORIZATION_LOG = re.compile(
    r"(?:Authorization|PRIVATE-TOKEN):\s*(?:(?:Basic|Bearer|token)\s+)?[^\s]+", re.IGNORECASE
)
_URL_USERINFO = re.compile(r"(https?://)[^/\s@]+@", re.IGNORECASE)
_MARKER_LOG_LINE = re.compile(r"^CURIE_[A-Z_]+=")
# Failed Job text leaves the cluster into thread history; keep it bounded.
_MAX_JOB_ERROR = 1500
_REPOSITORY_SEGMENT = re.compile(r"[A-Za-z0-9._-]+")

# How git sends the push credential, as the API names it (ADR 0197). GitHub
# is ``authorization_basic`` with ``x-access-token``; GitLab refuses a Bearer
# header, so the form travels with the credential instead of being assumed.
HeaderForm = Literal["authorization_basic", "authorization_bearer", "private_token"]
HEADER_FORMS: frozenset[str] = frozenset(get_args(HeaderForm))
# The Job's env names for the transport facts, read back on adoption.
_ORIGIN_ENV = "CODE_HOST_ORIGIN"
_HEADER_FORM_ENV = "CODE_HOST_HEADER_FORM"
# The same boot contract key the sandbox reads, named from its one declaration.
_CA_BUNDLE_ENV = BootEnv.env_key("repo_ca_bundle")
_CA_VOLUME = "code-host-trust"
# The per-publication ConfigMap key carrying the CA PEM. The Job lives in the
# publication namespace, so it must not reference the release namespace's
# codeHostTrust ConfigMap; the worker copies the PEM in instead.
_CA_CONFIG_MAP_KEY = "code-host-ca.pem"
# The apiserver's cap on a ConfigMap's data plus decoded binaryData.
_CONFIG_MAP_MAX_BYTES = 1_048_576


def _redact(text: str) -> str:
    text = _AUTHORIZATION_LOG.sub("Authorization: [REDACTED]", text)
    return _URL_USERINFO.sub(r"\1[REDACTED]@", text)


def _field(obj: Any, name: str, attr: str | None = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, attr or name, None)


class PublicationResourceError(RuntimeError):
    """A publication cannot be represented by the hardened Job contract."""


class PublicationScriptMismatch(PublicationResourceError):
    """An immutable ConfigMap matches except for a different publish.sh script."""


@dataclass(frozen=True)
class PublicationTransport:
    """Where and how the Job pushes, as the API's credential named it.

    None of these is secret. ``origin`` is the code host's scheme, host and
    optional base path; the clone URL is the origin plus the repository path.
    ``ca_bundle_ref`` is the path of a PEM bundle mounted in the Job, or None
    for the public trust store.
    """

    origin: str
    header_form: HeaderForm
    ca_bundle_ref: str | None = None


def clean_origin(origin: str) -> bool:
    """Whether ``origin`` is a credential-free HTTPS origin with no trailing slash."""

    try:
        parsed = urlsplit(origin)
        _ = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
        and not origin.endswith("/")
    )


def valid_repository_path(path: str) -> bool:
    """A repository path of two or more plain segments (``owner/name`` or deeper)."""

    segments = path.split("/")
    return len(segments) >= 2 and all(
        _REPOSITORY_SEGMENT.fullmatch(segment) and segment not in {".", ".."}
        for segment in segments
    )


def valid_base_branch(branch: str) -> bool:
    """Whether a required short branch name can name an exact heads ref."""

    return (
        isinstance(branch, str)
        and 0 < len(branch) <= 1024
        and branch not in {"@", "HEAD"}
        and not branch.startswith(("-", "/"))
        and not branch.endswith(("/", "."))
        and not any(char.isspace() for char in branch)
        and re.search(r"[\x00-\x20\x7f~^:?*\[\\]", branch) is None
        and not any(part in branch for part in ("..", "@{", "//"))
        and all(
            not part.startswith(".") and not part.endswith(".lock") for part in branch.split("/")
        )
    )


@dataclass(frozen=True)
class PublicationJobSettings:
    namespace: str
    runner_image: str
    image_pull_policy: str
    image_pull_secrets: tuple[str, ...]
    priority_class_name: str
    service_account_name: str
    owner_name: str
    git_user_name: str
    git_user_email: str
    cpu_request: str
    cpu_limit: str
    memory_request: str
    memory_limit: str
    ephemeral_request: str
    ephemeral_limit: str
    owner_uid: str | None = None
    active_deadline_seconds: int = 300
    git_timeout_seconds: int = 60
    # The worker's own mounted copy of the operator's code host CA bundle
    # (codeHostTrust.caBundle.configMapRef). Its PEM is copied into the
    # per-publication ConfigMap and mounted read-only at the path the
    # credential's ``ca_bundle_ref`` names. Empty means none is configured.
    ca_bundle_path: str = ""


@dataclass(frozen=True)
class PublicationPayload:
    publication_id: uuid.UUID
    revision_id: uuid.UUID
    revision_number: int
    repo_full_name: str
    clean_clone_url: str
    base_branch: str
    base_sha: str
    expected_prior_head: str
    expected_remote_head: str | None
    patch: bytes
    branch: str
    title: str
    transport: PublicationTransport
    # Earlier failed revisions whose pushed commit the Job may adopt with
    # proof instead of pushing (#5429); empty for an ordinary publication.
    adoptable_revision_ids: tuple[uuid.UUID, ...]
    branch_prefix: str | None = None
    publication_mode: Literal["base_conflict_merge"] | None = None
    lineage_base_sha: str | None = None
    expected_merge_sha: str | None = None


@dataclass(frozen=True)
class PublicationResourceNames:
    config_map: str
    secret: str
    job: str


@dataclass(frozen=True)
class PublicationResources:
    names: PublicationResourceNames
    config_map: dict[str, Any]
    secret: dict[str, Any]
    job: dict[str, Any]
    owner_uid: str


_ADOPTED_REVISION_MARKER = re.compile(
    r"^CURIE_ADOPTED_REVISION=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$",
    re.MULTILINE,
)


def marker_adopted_revision(logs: str) -> uuid.UUID | None:
    """The earlier revision whose pushed commit the Job adopted, from its marker."""

    match = _ADOPTED_REVISION_MARKER.search(logs)
    return uuid.UUID(match.group(1)) if match else None


def deterministic_publication_branch(publication_id: uuid.UUID) -> str:
    return f"curie/publication-{publication_id.hex}"


def publication_resource_names(
    publication_id: uuid.UUID, *, prepare_merge: bool = False
) -> PublicationResourceNames:
    suffix = publication_id.hex[:20] + ("-verify" if prepare_merge else "")
    return PublicationResourceNames(
        config_map=f"curie-publication-{suffix}",
        secret=f"curie-publication-{suffix}",
        job=f"curie-publication-{suffix}",
    )


_PUBLISH_SETUP = r"""#!/bin/bash
set -euo pipefail
umask 077
if [[ -n "${PUBLICATION_BRANCH_PREFIX:-}" && "$BRANCH" != "${PUBLICATION_BRANCH_PREFIX}"* ]]; then
  echo "publication branch does not carry the required prefix" >&2
  exit 1
fi

redact() {
  # Credentials are never deliberately logged. This filter is defence in depth
  # for diagnostics git returns: it drops userinfo from any URL, including the
  # configured origin's, and any credential header.
  auth_scheme='([Bb][Aa][Ss][Ii][Cc]|[Bb][Ee][Aa][Rr][Ee][Rr]|'
  auth_scheme+='[Tt][Oo][Kk][Ee][Nn])'
  sed -E -e 's#(https?://)[^/@[:space:]]*@#\1#g' \
      -e "s#(Authorization|PRIVATE-TOKEN):[[:space:]]*(${auth_scheme}[[:space:]]+)?"\
"[^[:space:]]+#Authorization: [REDACTED]#gI"
}

git_with_timeout() {
  # Git must not forward an operator credential to a redirected origin. Keep
  # this invocation-scoped so no credential or transport setting is persisted
  # in the checkout configuration. Only a confirmed pre-connection failure of
  # a network command is retried; a timeout or a failure after connecting may
  # already have reached the server.
  local max_attempts=1 attempt=1 network=0 status=0
  local err_file=/tmp/curie-connect-error trace_file=/tmp/curie-git-curl-trace
  if git_command_uses_network "$@"; then
    network=1
    max_attempts=3
  fi
  while true; do
    if (( network )); then
      : >"$trace_file"
      export GIT_TRACE_CURL="$trace_file" GIT_TRACE_CURL_NO_DATA=1
    else
      unset GIT_TRACE_CURL GIT_TRACE_CURL_NO_DATA
    fi
    status=0
    timeout --signal=TERM "${GIT_TIMEOUT_SECONDS}s" git -c http.followRedirects=false \
    -c include.path=/tmp/curie-git-auth.config "$@" 2>"$err_file" || status=$?
    redact <"$err_file" >&2
    if (( status == 0 )); then
      return 0
    fi
    if (( ! network )); then
      return "$status"
    fi
    if ! is_preconnect_failure "$status" "$err_file" "$trace_file"; then
      return "$status"
    fi
    log_connection_attempt "$attempt" "$max_attempts" "$trace_file"
    if (( attempt >= max_attempts )); then
      return "$status"
    fi
    attempt=$((attempt + 1))
    sleep 1
  done
}

git_command_uses_network() {
  local arg skip_next=0 subcommand=
  for arg in "$@"; do
    if (( skip_next )); then
      skip_next=0
      continue
    fi
    case "$arg" in
      -c|-C|--git-dir|--work-tree|--namespace|--exec-path|--config-env)
        skip_next=1
        ;;
      -*)
        ;;
      *)
        subcommand=$arg
        break
        ;;
    esac
  done
  case "$subcommand" in
    clone|fetch|ls-remote|push) return 0 ;;
    *) return 1 ;;
  esac
}

trace_connected() {
  grep -Eqi -- 'connected to |=> send header|<= recv ' "$1" 2>/dev/null
}

is_preconnect_failure() {
  local status=$1 err_file=$2 trace_file=$3
  if (( status == 124 || status == 137 )); then
    if [[ -n "$(attempted_addresses "$trace_file")" ]] && ! trace_connected "$trace_file"; then
      return 0
    fi
    return 1
  fi
  local failure_pattern='failed to connect to|connect to .+ failed'
  failure_pattern+='|couldn.t connect to server|could not resolve host'
  failure_pattern+='|temporary failure in name resolution|network is unreachable'
  failure_pattern+='|no route to host'
  if ! grep -Eqi -- "$failure_pattern" "$err_file"; then
    return 1
  fi
  if trace_connected "$trace_file"; then
    return 1
  fi
  return 0
}

validated_origin_host() {
  local host=${CODE_HOST_ORIGIN:-}
  host=${host#*://}
  host=${host%%/*}
  if [[ "$host" == \[* ]]; then
    host=${host%%]*}]
  else
    host=${host%%:*}
  fi
  if [[ "$host" =~ ^[A-Za-z0-9.-]+$ || "$host" =~ ^\[[0-9A-Fa-f:]+\]$ ]]; then
    printf '%s' "$host"
  else
    printf 'unknown'
  fi
}

attempted_addresses() {
  local trace_file=$1
  sed -nE \
    's/.*Trying (\[[0-9A-Fa-f:]+\]|[0-9A-Fa-f:.]+):[0-9]+.*/\1/p' \
    "$trace_file" 2>/dev/null | awk '!seen[$0]++'
}

log_connection_attempt() {
  local attempt=$1 max_attempts=$2 trace_file=$3 host address addresses
  host=$(validated_origin_host)
  addresses=$(attempted_addresses "$trace_file")
  if [[ -z "$addresses" ]]; then
    printf 'publication connection attempt %s/%s failed: host=%s address=unknown\n' \
      "$attempt" "$max_attempts" "$host" >&2
    return 0
  fi
  while IFS= read -r address; do
    printf 'publication connection attempt %s/%s failed: host=%s address=%s\n' \
      "$attempt" "$max_attempts" "$host" "$address" >&2
  done <<<"$addresses"
}

cleanup_auth() {
  rm -f /tmp/curie-git-user /tmp/curie-git-pass /tmp/curie-askpass \
    /tmp/curie-git-auth.config /tmp/curie-connect-error /tmp/curie-git-curl-trace
}
trap cleanup_auth EXIT

credential_path="${CURIE_CREDENTIAL_PATH:-/credentials/credential}"
patch_path="${CURIE_PATCH_PATH:-/publication/changes.patch}"
work_dir="${CURIE_WORK_DIR:-/work}"
export CURIE_CREDENTIAL_PATH="$credential_path"

if [[ "$CLEAN_CLONE_URL" != "$CODE_HOST_ORIGIN/"* ]]; then
  echo "publication clone URL is not under the code host origin" >&2
  exit 1
fi

# The header form decides how git presents the credential (ADR 0197). Basic is
# a username and password through askpass; any other form is one extra header
# scoped to the origin, written to an include file so it never enters argv or
# the environment.
python - <<'PY'
import base64
import os
from pathlib import Path

value = Path(os.environ["CURIE_CREDENTIAL_PATH"]).read_text().strip()
form = os.environ["CODE_HOST_HEADER_FORM"]
origin = os.environ["CODE_HOST_ORIGIN"]
user, password, header = "", "", ""
if form == "authorization_basic":
    scheme, _, encoded = value.partition(" ")
    if scheme.lower() != "basic":
        raise SystemExit("publication credential is not Basic authorization")
    try:
        user, password = base64.b64decode(encoded, validate=True).decode().split(":", 1)
    except (ValueError, UnicodeError):
        raise SystemExit("publication credential is not valid Basic authorization")
elif form == "authorization_bearer":
    if not value.lower().startswith("bearer "):
        raise SystemExit("publication credential is not Bearer authorization")
    header = f"Authorization: {value}"
elif form == "private_token":
    header = f"PRIVATE-TOKEN: {value}"
else:
    raise SystemExit("publication credential header form is unknown")
if any(char in value for char in "\r\n\0\"\\"):
    raise SystemExit("publication credential contains a forbidden character")
Path("/tmp/curie-git-user").write_text(user)
Path("/tmp/curie-git-pass").write_text(password)
config = f'[http "{origin}/"]\n\textraHeader = "{header}"\n' if header else ""
Path("/tmp/curie-git-auth.config").write_text(config)
PY

cat >/tmp/curie-askpass <<'ASKPASS'
#!/bin/sh
case "$1" in
  *sername*) cat /tmp/curie-git-user ;;
  *) cat /tmp/curie-git-pass ;;
esac
ASKPASS
chmod 0700 /tmp/curie-askpass
export GIT_ASKPASS=/tmp/curie-askpass
export GIT_TERMINAL_PROMPT=0

"""

_REQUIRE_PATCH = r"""if [[ ! -s "$patch_path" ]]; then
  echo "publication Job requires a non-empty patch" >&2
  exit 1
fi

"""

_CLONE = r"""mkdir -p "$work_dir"
cd "$work_dir"
git_with_timeout clone "$CLEAN_CLONE_URL" repo 2> >(redact >&2)
cd repo
git_with_timeout remote set-url origin "$CLEAN_CLONE_URL"
git_with_timeout config --get remote.origin.url | grep -Fx "$CLEAN_CLONE_URL" >/dev/null
"""

_PUSH_PATCH = r"""if ! git_with_timeout cat-file -e "${BASE_SHA}^{commit}" 2>/dev/null; then
  git_with_timeout fetch --depth=1 origin "$BASE_SHA" 2> >(redact >&2)
fi
git_with_timeout checkout --detach "$BASE_SHA" 2> >(redact >&2)
git_with_timeout switch -c "$BRANCH" 2> >(redact >&2)
# A publication recovery (#5429) may find the branch already holding the commit
# an earlier failed revision of this lineage pushed. It adopts that head only
# with proof: the commit is the branch tip it fetched, has one parent on the
# expected history, carries exactly one revision marker naming an adoptable
# revision, and its tree is exactly this patch on that parent, replayed as
# this script replays it. It prints the adopted revision and pushes nothing.
adoptable_head_revision() {
  local head=$1 fetched markers revision parent proof_commit
  local -a fields
  [[ -n "${ADOPTABLE_REVISION_IDS:-}" && -n "$head" ]] || return 1
  git_with_timeout fetch --no-tags origin "refs/heads/$BRANCH" >&2 2> >(redact >&2) || return 1
  fetched=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}') || return 1
  [[ "$fetched" == "$head" ]] || return 1
  read -r -a fields <<<"$(git_with_timeout rev-list --parents -n 1 "$head")" || return 1
  [[ "${#fields[@]}" -eq 2 && "${fields[0]}" == "$head" ]] || return 1
  parent=${fields[1]}
  if [[ "$parent" != "$BASE_SHA" ]]; then
    # Only a first publication replays onto a moved base tip.
    [[ -z "$EXPECTED_REMOTE_HEAD" ]] || return 1
    git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$parent" || return 1
  fi
  markers=$(git_with_timeout log -1 --format=%B "$head" | grep -E '^Curie-Revision: ') || return 1
  [[ "$markers" != *$'\n'* ]] || return 1
  revision=${markers#Curie-Revision: }
  [[ "$revision" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || return 1
  [[ " $ADOPTABLE_REVISION_IDS " == *" $revision "* ]] || return 1
  git_with_timeout apply --check --binary "$patch_path" >&2 || return 1
  git_with_timeout apply --binary "$patch_path" >&2 || return 1
  git_with_timeout add --all >&2 || return 1
  ! git_with_timeout diff --cached --quiet || return 1
  git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" commit \
    -m "adoption proof" >&2 || return 1
  proof_commit=$(git_with_timeout rev-parse HEAD) || return 1
  if [[ "$parent" != "$BASE_SHA" ]]; then
    git_with_timeout checkout --detach "$parent" >&2 2> >(redact >&2) || return 1
    git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
      cherry-pick "$proof_commit" >&2 2> >(redact >&2) || return 1
  fi
  [[ "$(git_with_timeout rev-parse --verify 'HEAD^{tree}')" == \
    "$(git_with_timeout rev-parse --verify "$head^{tree}")" ]] || return 1
  printf '%s\n' "$revision"
}

remote_head=$(git_with_timeout ls-remote origin "refs/heads/$BRANCH" \
  2> >(redact >&2) | awk '{print $1}')
if [[ "$remote_head" != "$EXPECTED_REMOTE_HEAD" ]]; then
  if adopted_revision=$(adoptable_head_revision "$remote_head"); then
    echo "CURIE_ADOPTED_REVISION=$adopted_revision"
    echo "CURIE_COMMIT_SHA=$remote_head"
    exit 0
  fi
  echo "publication branch head conflict" >&2
  exit 1
fi
git_with_timeout apply --check --binary "$patch_path"
git_with_timeout apply --binary "$patch_path"
git_with_timeout add --all
if git_with_timeout diff --cached --quiet; then
  echo "publication patch produced no changes" >&2
  exit 1
fi
git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" commit \
  -m "$COMMIT_TITLE" -m "Curie-Revision: $REVISION_ID"
if [[ -z "$EXPECTED_REMOTE_HEAD" ]]; then
  if [[ -z "$BASE_BRANCH" || "$BASE_BRANCH" == -* ]] || \
      ! git_with_timeout check-ref-format "refs/heads/$BASE_BRANCH"; then
    echo "publication base branch is invalid" >&2
    exit 1
  fi
  approved_commit=$(git_with_timeout rev-parse HEAD)
  git_with_timeout fetch --no-tags origin "refs/heads/$BASE_BRANCH" 2> >(redact >&2)
  base_tip=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}')
  if [[ "$base_tip" != "$BASE_SHA" ]]; then
    replay_reason=publication_base_moved_replay_failed
    if git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$base_tip"; then
      if git_with_timeout checkout --detach "$base_tip" 2> >(redact >&2); then
        if git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
            cherry-pick "$approved_commit" 2> >(redact >&2); then
          replay_reason=
        else
          replay_status=$?
          if [[ "$replay_status" -eq 1 ]]; then
            if conflicts=$(git_with_timeout diff --name-only --diff-filter=U); then
              if [[ -n "$conflicts" ]]; then
                replay_reason=publication_base_moved_conflict
              elif git_with_timeout rev-parse --verify CHERRY_PICK_HEAD >/dev/null 2>&1 && \
                  git_with_timeout diff --cached --quiet; then
                replay_reason=publication_base_moved_empty
              fi
            fi
          fi
        fi
      fi
    else
      ancestry_status=$?
      if [[ "$ancestry_status" -eq 1 ]]; then
        replay_reason=publication_base_moved_unrelated
      fi
    fi
    if [[ -n "$replay_reason" ]]; then
      case "$replay_reason" in
        publication_base_moved_conflict) detail='approved patch does not apply to the new tip' ;;
        publication_base_moved_empty) detail='approved patch replay produced no changes' ;;
        publication_base_moved_unrelated)
          detail='new tip does not descend from the approved base' ;;
        *) detail='approved patch replay failed' ;;
      esac
      echo "$replay_reason: base branch $BASE_BRANCH moved from $BASE_SHA to $base_tip; $detail" >&2
      exit 1
    fi
  fi
fi
commit_sha=$(git_with_timeout rev-parse HEAD)
# The lease is the branch guard: the push lands only if the remote branch still
# holds the head this revision was approved against.
git_with_timeout push \
  --force-with-lease=refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD \
  origin "HEAD:refs/heads/$BRANCH" 2> >(redact >&2)
echo "CURIE_COMMIT_SHA=$commit_sha"
"""


_PUBLISH_SCRIPT = _PUBLISH_SETUP + _REQUIRE_PATCH + _CLONE + _PUSH_PATCH

# The commit must be reproducible after the Job, its logs, or the push response
# is lost. The immutable first parent's committer date fixes both Git dates.
# Only the publisher writes markers. Prefix Git diagnostics, including remote
# text, before they enter the same pod log stream as the publisher's stdout.
_CONFLICT_LOGS = """exec 3>&1
exec > >(sed -u 's/^/git: /' >&2) 2>&1
"""
_CONFLICT_CANDIDATE = (
    _PUBLISH_SETUP
    + _CONFLICT_LOGS
    + _REQUIRE_PATCH
    + _CLONE
    + r"""
[[ "$PUBLICATION_MODE" == "base_conflict_merge" ]]
[[ "$EXPECTED_REMOTE_HEAD" == "$EXPECTED_PRIOR_HEAD" ]]
git_with_timeout read-tree "$BASE_SHA"
git_with_timeout apply --cached --binary "$patch_path"
tree=$(git_with_timeout write-tree)
if [[ "$tree" == "$(git_with_timeout rev-parse --verify "${BASE_SHA}^{tree}")" ]]; then
  echo "conflict publication patch produced no changes" >&2
  exit 1
fi
date=$(git_with_timeout show --no-patch --format=%cI "$EXPECTED_PRIOR_HEAD")
export GIT_AUTHOR_DATE="$date" GIT_COMMITTER_DATE="$date"

remote_branch_head() {
  git_with_timeout ls-remote --exit-code origin "refs/heads/$BRANCH" 2> >(redact >&2) |
    awk '{print $1}'
}

commit_sha=$(git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
  commit-tree "$tree" -p "$EXPECTED_PRIOR_HEAD" -p "$BASE_SHA" \
  -m "$COMMIT_TITLE" -m "Curie-Revision: $REVISION_ID")
markers=$(git_with_timeout show --no-patch --format=%B "$commit_sha" | grep '^Curie-Revision:')
if [[ "$markers" != "Curie-Revision: $REVISION_ID" ]]; then
  echo "conflict publication requires exactly one revision marker" >&2
  exit 1
fi
git_with_timeout fetch --no-tags origin "refs/heads/$BASE_BRANCH" 2> >(redact >&2)
base_tip=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}')
if ! git_with_timeout merge-base --is-ancestor "$LINEAGE_BASE_SHA" "$BASE_SHA" || \
   ! git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$base_tip"; then
  echo "admitted publication base is no longer on the stored base branch history" >&2
  exit 1
fi
if git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$EXPECTED_PRIOR_HEAD"; then
  echo "publication head already contains the admitted base" >&2
  exit 1
elif [[ "$?" != 1 ]]; then
  echo "publication head ancestry could not be verified" >&2
  exit 1
fi
remote_head=$(remote_branch_head)
"""
)
_CONFLICT_PREPARE_SCRIPT = (
    _CONFLICT_CANDIDATE
    + r"""if [[ "$remote_head" != "$EXPECTED_PRIOR_HEAD" ]]; then
  echo "publication branch head conflict" >&2
  exit 1
fi
echo "CURIE_PREPARED_MERGE_SHA=$commit_sha" >&3
"""
)
_CONFLICT_PUBLISH_SCRIPT = (
    _CONFLICT_CANDIDATE
    + r"""if [[ "$commit_sha" != "$EXPECTED_MERGE_SHA" ]]; then
  echo "prepared merge SHA does not match the reconstructed commit" >&2
  exit 1
fi
if [[ "$remote_head" == "$EXPECTED_MERGE_SHA" ]]; then
  echo "CURIE_COMMIT_SHA=$commit_sha" >&3
  exit 0
fi
if [[ "$remote_head" != "$EXPECTED_REMOTE_HEAD" ]]; then
  echo "publication branch head conflict" >&2
  exit 1
fi
if ! git_with_timeout push --force-with-lease="refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD" \
    origin "$commit_sha:refs/heads/$BRANCH" 2> >(redact >&2); then
  [[ "$(remote_branch_head)" == "$commit_sha" ]] || exit 1
fi
echo "CURIE_COMMIT_SHA=$commit_sha" >&3
"""
)

# Exact predecessor scripts a worker may meet in an immutable ConfigMap created
# by the release before the connect-retry change (#6436). The expected script's
# digest selects the one supported predecessor; any other script is refused.
_PUBLICATION_SCRIPT_PREDECESSORS: dict[str, frozenset[str]] = {
    hashlib.sha256(_PUBLISH_SCRIPT.encode()).hexdigest(): frozenset({
        "85fe5bd4116075bbb5b1f389f2e75d7ff26acbdc5f8f6a46f3f3575b3af54c37"
    }),
    hashlib.sha256(_CONFLICT_PREPARE_SCRIPT.encode()).hexdigest(): frozenset({
        "6e6c581082f09be767818e5c5c8b038e6a7dddf696a2474eeb17a59d65bbaf83"
    }),
    hashlib.sha256(_CONFLICT_PUBLISH_SCRIPT.encode()).hexdigest(): frozenset({
        "3c3f2bb76fe8307db127ffd0eda50da513a0c5edb5d08c042e8343bbd0905846"
    }),
}


def _owner_reference(settings: PublicationJobSettings, owner_uid: str) -> list[dict[str, Any]]:
    return [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "name": settings.owner_name,
            "uid": owner_uid,
            "controller": False,
            "blockOwnerDeletion": False,
        }
    ]


def publication_branch_is_valid(branch: str, branch_prefix: str | None) -> bool:
    """Accept a stored lineage branch without renaming it.

    Historical branches stay under ``curie/``. A platform-named automatic
    branch (``<prefix>publication-<hex>``) stays valid after the operator
    clears that prefix. An optional prefix, when still recorded, must match.
    Components that git itself rejects (``.lock``, a trailing dot, ``..``)
    never pass.
    """

    if ".." in branch or branch.startswith(("/", ".")) or "//" in branch or branch.endswith("/"):
        return False
    parts = branch.split("/")
    if any(not part or part.endswith(".lock") or part.endswith(".") for part in parts):
        return False
    if branch_prefix:
        rest = branch.removeprefix(branch_prefix)
        if not (
            branch.startswith(branch_prefix)
            and rest != ""
            and re.fullmatch(r"[A-Za-z0-9._/-]+", rest) is not None
        ):
            return False
    historical = re.fullmatch(r"curie/[A-Za-z0-9._/-]+", branch) is not None
    named = (
        re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}/publication-[0-9a-f]+", branch) is not None
    )
    return historical or named


def _valid_publication_branch(payload: PublicationPayload) -> bool:
    return publication_branch_is_valid(payload.branch, payload.branch_prefix)


def _check_transport(
    payload: PublicationPayload, settings: PublicationJobSettings
) -> tuple[str, str] | None:
    """Refuse a transport the Job cannot honor; the CA mount directory and file, or None."""

    transport = payload.transport
    if not clean_origin(transport.origin):
        raise PublicationResourceError("publication code host origin is not clean HTTPS")
    if transport.header_form not in HEADER_FORMS:
        raise PublicationResourceError("publication credential header form is unknown")
    if not valid_repository_path(payload.repo_full_name):
        raise PublicationResourceError("publication repository path is invalid")
    parsed_clone = urlsplit(payload.clean_clone_url)
    if (
        parsed_clone.username is not None
        or parsed_clone.password is not None
        or payload.clean_clone_url != f"{transport.origin}/{payload.repo_full_name}.git"
    ):
        raise PublicationResourceError(
            "publication clone URL does not match the requested repository"
        )
    ref = transport.ca_bundle_ref
    if ref is None:
        return None
    directory, filename = posixpath.split(posixpath.normpath(ref))
    if (
        not ref.startswith("/")
        or posixpath.normpath(ref) != ref
        or not filename
        or directory in {"", "/"}
        or directory.startswith(("/publication", "/credentials", "/work", "/tmp"))
    ):
        raise PublicationResourceError("publication CA bundle reference is not a mountable path")
    return directory, filename


def _read_ca_bundle(settings: PublicationJobSettings) -> str:
    """The PEM the worker mounted from codeHostTrust, for the Job's own ConfigMap.

    Errors name the path only; the bundle's content is never logged.
    """

    if not settings.ca_bundle_path:
        raise PublicationResourceError(
            "the credential names a code host CA bundle but the worker has no "
            "codeHostTrust bundle mounted to hand the publication Job"
        )
    try:
        with open(settings.ca_bundle_path, encoding="utf-8") as handle:
            pem = handle.read(_CONFIG_MAP_MAX_BYTES + 1)
    except (OSError, UnicodeDecodeError) as exc:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} is unreadable"
        ) from exc
    if "-----BEGIN CERTIFICATE-----" not in pem:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} holds no "
            "PEM certificate"
        )
    return pem


def build_publication_resources(
    payload: PublicationPayload,
    *,
    credential: str,
    settings: PublicationJobSettings,
    prepare_merge: bool = False,
) -> PublicationResources:
    if len(payload.patch) > MAX_PATCH_BYTES:
        raise PublicationResourceError(
            f"publication patch exceeds the {MAX_PATCH_BYTES} raw-byte limit"
        )
    if payload.publication_mode not in (None, "base_conflict_merge"):
        raise PublicationResourceError("publication mode is unknown")
    conflict = payload.publication_mode == "base_conflict_merge"
    script = _CONFLICT_PUBLISH_SCRIPT if conflict else _PUBLISH_SCRIPT
    if prepare_merge:
        if not conflict:
            raise PublicationResourceError("only a conflict merge can be prepared")
        script = _CONFLICT_PREPARE_SCRIPT
    if not payload.patch:
        # A metadata-only revision has nothing to push; the API applies it.
        raise PublicationResourceError("the publication Job only pushes a non-empty patch")
    if not _valid_publication_branch(payload):
        raise PublicationResourceError("publication branch is not a valid stored lineage branch")
    if not valid_base_branch(payload.base_branch):
        raise PublicationResourceError("publication base branch is not a valid short branch name")
    if re.fullmatch(r"[0-9a-f]{40,64}", payload.base_sha) is None:
        raise PublicationResourceError(
            "publication base SHA must be 40-64 lowercase hexadecimal characters"
        )
    if re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_prior_head) is None:
        raise PublicationResourceError(
            "publication expected prior head must be 40-64 lowercase hexadecimal characters"
        )
    if conflict:
        if payload.adoptable_revision_ids:
            raise PublicationResourceError(
                "conflict publication cannot adopt predecessor revisions"
            )
        if (
            payload.expected_remote_head != payload.expected_prior_head
            or payload.base_sha == payload.expected_prior_head
            or payload.lineage_base_sha is None
            or re.fullmatch(r"[0-9a-f]{40,64}", payload.lineage_base_sha) is None
        ):
            raise PublicationResourceError("conflict publication has invalid merge parents or base")
        if any(line.startswith("Curie-Revision:") for line in payload.title.splitlines()):
            raise PublicationResourceError("publication title contains a revision marker")
    elif payload.base_sha != payload.expected_prior_head:
        raise PublicationResourceError("publication base SHA does not match expected prior head")
    if payload.expected_remote_head is not None and (
        re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_remote_head) is None
        or payload.expected_remote_head != payload.expected_prior_head
    ):
        raise PublicationResourceError("publication expected remote head is invalid")
    if payload.revision_number <= 0:
        raise PublicationResourceError("publication revision number must be positive")
    if payload.revision_id in payload.adoptable_revision_ids or len(
        set(payload.adoptable_revision_ids)
    ) != len(payload.adoptable_revision_ids):
        raise PublicationResourceError("publication adoptable revisions are invalid")
    if conflict and not prepare_merge:
        if (
            payload.expected_merge_sha is None
            or re.fullmatch(r"[0-9a-f]{40,64}", payload.expected_merge_sha) is None
            or payload.expected_merge_sha in (payload.expected_prior_head, payload.base_sha)
        ):
            raise PublicationResourceError("the conflict push requires a recorded merge SHA")
    elif payload.expected_merge_sha is not None:
        raise PublicationResourceError("only the conflict push accepts a recorded merge SHA")
    ca_mount = _check_transport(payload, settings)
    ca_pem = _read_ca_bundle(settings) if ca_mount is not None else None
    config_map_bytes = len(payload.patch) + len(script.encode())
    if ca_pem is not None:
        config_map_bytes += len(ca_pem.encode())
    if config_map_bytes > _CONFIG_MAP_MAX_BYTES:
        raise PublicationResourceError(
            "publication patch and code host CA bundle exceed the ConfigMap size limit"
        )
    if not credential.strip():
        raise PublicationResourceError("publication credential is empty")
    if min(settings.active_deadline_seconds, settings.git_timeout_seconds) <= 0:
        raise PublicationResourceError("publication timeouts must be positive")
    names = publication_resource_names(payload.publication_id, prepare_merge=prepare_merge)
    owner_uid = settings.owner_uid or str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"curie:{settings.namespace}:{settings.owner_name}")
    )
    labels = {
        "app.kubernetes.io/managed-by": "curie",
        "curietech.ai/component": "publication",
        "curietech.ai/publication-id": str(payload.publication_id),
    }
    contract = {
        "publication_id": str(payload.publication_id),
        "revision_id": str(payload.revision_id),
        "revision_number": payload.revision_number,
        "repo_full_name": payload.repo_full_name,
        "clean_clone_url": payload.clean_clone_url,
        "origin": payload.transport.origin,
        "header_form": payload.transport.header_form,
        "ca_bundle_ref": payload.transport.ca_bundle_ref,
        # The Job mounts the CA from its own ConfigMap. A Job without a CA keeps
        # exactly the hash input it had before the PEM moved there, so a worker
        # upgrade still adopts the Jobs it left running.
        "ca_bundle_config_map": names.config_map if ca_pem is not None else None,
        "ca_bundle_key": _CA_CONFIG_MAP_KEY if ca_pem is not None else None,
        "base_branch": payload.base_branch,
        "base_sha": payload.base_sha,
        "expected_prior_head": payload.expected_prior_head,
        "expected_remote_head": payload.expected_remote_head,
        "patch_sha256": hashlib.sha256(payload.patch).hexdigest(),
        "branch": payload.branch,
        "title": payload.title,
        "branch_prefix": payload.branch_prefix,
        "service_account_name": settings.service_account_name,
        "active_deadline_seconds": settings.active_deadline_seconds,
        "git_timeout_seconds": settings.git_timeout_seconds,
    }
    if payload.expected_merge_sha is not None:
        contract["expected_merge_sha"] = payload.expected_merge_sha
    if prepare_merge:
        contract["prepare_merge"] = True
    if conflict:
        contract["publication_mode"] = payload.publication_mode
        contract["lineage_base_sha"] = payload.lineage_base_sha
    if ca_pem is not None:
        contract["ca_bundle_sha256"] = hashlib.sha256(ca_pem.encode()).hexdigest()
    adoptable = " ".join(str(revision) for revision in payload.adoptable_revision_ids)
    if adoptable:
        # Absent for an ordinary publication, so its hash input is unchanged
        # and a worker upgrade still adopts the Jobs it left running.
        contract["adoptable_revision_ids"] = adoptable
    annotations = {
        "curietech.ai/publication-contract-sha256": hashlib.sha256(
            json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    }
    metadata: dict[str, Any] = {
        "namespace": settings.namespace,
        "labels": labels,
        "annotations": annotations,
        "ownerReferences": _owner_reference(settings, owner_uid),
    }
    config_map: dict[str, Any] = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {**metadata, "name": names.config_map},
        "immutable": True,
        "binaryData": {
            "changes.patch": base64.b64encode(payload.patch).decode("ascii"),
        },
        "data": {"publish.sh": script},
    }
    if ca_pem is not None:
        config_map["data"][_CA_CONFIG_MAP_KEY] = ca_pem
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {**metadata, "name": names.secret},
        "immutable": True,
        "type": "Opaque",
        "stringData": {"credential": credential},
    }
    env = [
        {"name": "REPO_FULL_NAME", "value": payload.repo_full_name},
        {"name": "CLEAN_CLONE_URL", "value": payload.clean_clone_url},
        {"name": _ORIGIN_ENV, "value": payload.transport.origin},
        {"name": _HEADER_FORM_ENV, "value": payload.transport.header_form},
        {"name": "BASE_BRANCH", "value": payload.base_branch},
        {"name": "BASE_SHA", "value": payload.base_sha},
        {"name": "BRANCH", "value": payload.branch},
        {"name": "REVISION_ID", "value": str(payload.revision_id)},
        {"name": "REVISION_NUMBER", "value": str(payload.revision_number)},
        {"name": "EXPECTED_PRIOR_HEAD", "value": payload.expected_prior_head},
        {"name": "EXPECTED_REMOTE_HEAD", "value": payload.expected_remote_head or ""},
        {"name": "COMMIT_TITLE", "value": payload.title},
        {"name": "PUBLICATION_BRANCH_PREFIX", "value": payload.branch_prefix or ""},
        {"name": "GIT_USER_NAME", "value": settings.git_user_name},
        {"name": "GIT_USER_EMAIL", "value": settings.git_user_email},
        {"name": "GIT_TIMEOUT_SECONDS", "value": str(settings.git_timeout_seconds)},
    ]
    if payload.expected_merge_sha is not None:
        env.append({"name": "EXPECTED_MERGE_SHA", "value": payload.expected_merge_sha})
    if conflict:
        env.append({"name": "PUBLICATION_MODE", "value": "base_conflict_merge"})
        assert payload.lineage_base_sha is not None
        env.append({"name": "LINEAGE_BASE_SHA", "value": payload.lineage_base_sha})
    if adoptable:
        env.append({"name": "ADOPTABLE_REVISION_IDS", "value": adoptable})
    volume_mounts: list[dict[str, Any]] = [
        {"name": "publication", "mountPath": "/publication", "readOnly": True},
        {"name": "credentials", "mountPath": "/credentials", "readOnly": True},
        {"name": "work", "mountPath": "/work"},
        {"name": "tmp", "mountPath": "/tmp"},
    ]
    volumes: list[dict[str, Any]] = [
        {"name": "publication", "configMap": {"name": names.config_map}},
        {"name": "credentials", "secret": {"secretName": names.secret}},
        {"name": "work", "emptyDir": {"sizeLimit": "2Gi"}},
        {"name": "tmp", "emptyDir": {"sizeLimit": "16Mi"}},
    ]
    if ca_mount is not None:
        # One trust bundle for git and any HTTP client, at the path the
        # credential named (ADR 0197). Unset, nothing here changes.
        ca_directory, ca_file = ca_mount
        ca_path = posixpath.join(ca_directory, ca_file)
        env.extend(
            {"name": name, "value": ca_path}
            for name in (_CA_BUNDLE_ENV, "GIT_SSL_CAINFO", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
        )
        volume_mounts.append({"name": _CA_VOLUME, "mountPath": ca_directory, "readOnly": True})
        volumes.append(
            {
                "name": _CA_VOLUME,
                "configMap": {
                    "name": names.config_map,
                    "items": [{"key": _CA_CONFIG_MAP_KEY, "path": ca_file}],
                },
            }
        )
    pod_spec: dict[str, Any] = {
        "serviceAccountName": settings.service_account_name,
        "automountServiceAccountToken": False,
        "restartPolicy": "Never",
        "priorityClassName": settings.priority_class_name,
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 1000,
            "runAsGroup": 1000,
            "fsGroup": 1000,
            "fsGroupChangePolicy": "OnRootMismatch",
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "imagePullSecrets": [{"name": name} for name in settings.image_pull_secrets],
        "containers": [
            {
                "name": "publish",
                "image": settings.runner_image,
                "imagePullPolicy": settings.image_pull_policy,
                "command": ["/bin/bash", "/publication/publish.sh"],
                "env": env,
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "capabilities": {"drop": ["ALL"]},
                    "readOnlyRootFilesystem": True,
                },
                "resources": {
                    "requests": {
                        "cpu": settings.cpu_request,
                        "memory": settings.memory_request,
                        "ephemeral-storage": settings.ephemeral_request,
                    },
                    "limits": {
                        "cpu": settings.cpu_limit,
                        "memory": settings.memory_limit,
                        "ephemeral-storage": settings.ephemeral_limit,
                    },
                },
                "volumeMounts": volume_mounts,
            }
        ],
        "volumes": volumes,
    }
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {**metadata, "name": names.job},
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": settings.active_deadline_seconds,
            "ttlSecondsAfterFinished": 3600,
            "template": {
                "metadata": {"labels": dict(labels)},
                "spec": pod_spec,
            },
        },
    }
    return PublicationResources(
        names=names,
        config_map=config_map,
        secret=secret,
        job=job,
        owner_uid=owner_uid,
    )


def _as_serialized_mapping(obj: Any) -> dict[str, Any]:
    if isinstance(obj, dict):
        return copy.deepcopy(obj)
    serialized = k8s_client.ApiClient().sanitize_for_serialization(obj)  # type: ignore[no-untyped-call]
    if not isinstance(serialized, dict):
        raise PublicationResourceError("Kubernetes returned a non-object publication resource")
    return serialized


def _expected_projection(observed: Any, expected: Any) -> Any:
    """Project API-defaulted state onto the immutable submitted contract.

    The apiserver omits empty strings, lists and maps (omitempty), so an
    absent observed field matches an exactly-empty expected one. Absent and
    empty are identical to the kubelet; ``0``/``False`` never qualify.
    """

    if observed is None and (
        (type(expected) is str and expected == "")
        or (type(expected) is list and len(expected) == 0)
        or (type(expected) is dict and len(expected) == 0)
    ):
        return expected

    if isinstance(expected, dict):
        if not isinstance(observed, dict):
            return observed
        return {
            key: _expected_projection(observed.get(key), value) for key, value in expected.items()
        }
    if isinstance(expected, list):
        if not isinstance(observed, list) or len(observed) != len(expected):
            return observed
        return [
            _expected_projection(observed_value, expected_value)
            for observed_value, expected_value in zip(observed, expected, strict=True)
        ]
    return observed


def _image_repository(image: str) -> str:
    repository = image.split("@", 1)[0]
    if repository.rfind(":") > repository.rfind("/"):
        repository = repository.rsplit(":", 1)[0]
    return repository


def validate_adopted_resource(
    kind: str,
    expected: dict[str, Any],
    observed: Any,
    *,
    compare_secret_value: bool = True,
) -> None:
    """Fail closed unless an exact-name object carries our immutable contract.

    Kubernetes defaults fields after creation, so Jobs compare the submitted
    spec projection plus explicit pod escape hatches. Secret credential bytes
    are compared without logging while a matching Job exists. If its Job no
    longer exists, ``apply`` uses only an exact-name metadata/key-shape GET
    (never a list), then UID-replaces the immutable Secret with the freshly
    redeemed credential before creating another Job.
    """

    actual = _as_serialized_mapping(observed)
    expected_metadata = expected["metadata"]
    metadata_contract = {
        key: expected_metadata[key]
        for key in ("name", "namespace", "labels", "annotations", "ownerReferences")
    }
    if _expected_projection(actual.get("metadata"), metadata_contract) != metadata_contract:
        raise PublicationResourceError(
            f"refusing to adopt {kind} {expected_metadata['name']!r}: metadata contract mismatch"
        )

    if kind == "ConfigMap":
        contract = {
            "immutable": expected["immutable"],
            "binaryData": expected["binaryData"],
            "data": expected["data"],
        }
        if _expected_projection(actual, contract) != contract:
            expected_data = contract["data"]
            actual_data = actual.get("data")
            expected_script = expected_data.get("publish.sh")
            observed_script = (
                actual_data.get("publish.sh") if isinstance(actual_data, dict) else None
            )
            predecessors = (
                _PUBLICATION_SCRIPT_PREDECESSORS.get(
                    hashlib.sha256(expected_script.encode()).hexdigest(), frozenset()
                )
                if isinstance(expected_script, str)
                else frozenset()
            )
            script_only = (
                actual.get("immutable") is expected["immutable"]
                and _expected_projection(actual.get("binaryData"), contract["binaryData"])
                == contract["binaryData"]
                and isinstance(actual_data, dict)
                and set(actual_data) == set(expected_data)
                and isinstance(observed_script, str)
                and hashlib.sha256(observed_script.encode()).hexdigest() in predecessors
                and all(
                    key == "publish.sh" or actual_data.get(key) == value
                    for key, value in expected_data.items()
                )
            )
            if script_only:
                raise PublicationScriptMismatch(
                    f"refusing to adopt ConfigMap {expected_metadata['name']!r}: payload mismatch"
                )
            raise PublicationResourceError(
                f"refusing to adopt ConfigMap {expected_metadata['name']!r}: payload mismatch"
            )
        return

    if kind == "Secret":
        actual_keys = set((actual.get("data") or actual.get("stringData") or {}).keys())
        if (
            actual.get("immutable") is not True
            or actual.get("type") != expected["type"]
            or actual_keys != {"credential"}
        ):
            raise PublicationResourceError(
                f"refusing to adopt Secret {expected_metadata['name']!r}: immutable shape mismatch"
            )
        if compare_secret_value:
            encoded = (actual.get("data") or {}).get("credential")
            if not isinstance(encoded, str) or not encoded:
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                )
            try:
                actual_credential = base64.b64decode(encoded, validate=True).decode()
            except (TypeError, ValueError, UnicodeError) as exc:
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                ) from exc
            expected_credential = str(expected["stringData"]["credential"])
            if not hmac.compare_digest(actual_credential, expected_credential):
                raise PublicationResourceError(
                    f"refusing to adopt Secret {expected_metadata['name']!r}: credential mismatch"
                )
        return

    if kind != "Job":
        raise PublicationResourceError(f"unknown publication resource kind {kind!r}")
    pod_spec = ((actual.get("spec") or {}).get("template") or {}).get("spec") or {}
    expected_containers = expected["spec"]["template"]["spec"]["containers"]
    for container in pod_spec.get("containers") or []:
        if container.get("name") != "publish":
            continue
        expected_image = next(
            item["image"] for item in expected_containers if item["name"] == "publish"
        )
        image = container.get("image")
        if isinstance(image, str) and _image_repository(image) == _image_repository(expected_image):
            container["image"] = expected_image
    if _expected_projection(actual.get("spec"), expected["spec"]) != expected["spec"]:
        raise PublicationResourceError(
            f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
        )
    for container in pod_spec.get("containers") or []:
        # The expected-shape projection ignores keys the expected side never
        # set, so an omitted literal env "value" tolerates any actual key on
        # that item -- including a planted valueFrom that redirects the
        # container to read an attacker-chosen Secret/ConfigMap value. Refuse
        # any env entry outside name/value, and any envFrom, explicitly.
        for env_item in container.get("env") or []:
            if set(env_item) - {"name", "value"}:
                raise PublicationResourceError(
                    f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
                )
        if container.get("envFrom"):
            raise PublicationResourceError(
                f"refusing to adopt Job {expected_metadata['name']!r}: spec mismatch"
            )
    forbidden = {
        "hostNetwork": pod_spec.get("hostNetwork"),
        "hostPID": pod_spec.get("hostPID"),
        "hostIPC": pod_spec.get("hostIPC"),
        "shareProcessNamespace": pod_spec.get("shareProcessNamespace"),
        "initContainers": pod_spec.get("initContainers"),
        "ephemeralContainers": pod_spec.get("ephemeralContainers"),
    }
    if any(value not in (None, False, []) for value in forbidden.values()):
        raise PublicationResourceError(
            f"refusing to adopt Job {expected_metadata['name']!r}: pod security mismatch"
        )


def job_transport(job: Any) -> PublicationTransport | None:
    """The transport facts an existing Job was built with, from its env.

    Adoption rebuilds the expected resources from these and validates the
    whole Job against them, so a Job whose facts were altered fails the same
    contract check as any other mismatch. None when the Job names none.
    """

    serialized = _as_serialized_mapping(job)
    pod_spec = (((serialized.get("spec") or {}).get("template") or {}).get("spec")) or {}
    containers = pod_spec.get("containers") or []
    if len(containers) != 1:
        return None
    env = {
        item.get("name"): item.get("value")
        for item in containers[0].get("env") or []
        if isinstance(item, dict)
    }
    origin, header_form = env.get(_ORIGIN_ENV), env.get(_HEADER_FORM_ENV)
    ca_bundle_ref = env.get(_CA_BUNDLE_ENV)
    if not isinstance(origin, str) or header_form not in HEADER_FORMS:
        return None
    return PublicationTransport(
        origin=origin,
        header_form=cast(HeaderForm, header_form),
        ca_bundle_ref=ca_bundle_ref if isinstance(ca_bundle_ref, str) else None,
    )


class KubernetesPublicationCluster:
    """Create-or-adopt the deterministic resource set on a real apiserver."""

    def __init__(self, namespace: str, *, kubeconfig: str | None = None) -> None:
        try:
            k8s_config.load_incluster_config()  # type: ignore[no-untyped-call]
        except k8s_config.ConfigException:
            k8s_config.load_kube_config(config_file=kubeconfig)  # type: ignore[no-untyped-call]
        self.namespace = namespace
        self._core = k8s_client.CoreV1Api()
        self._batch = k8s_client.BatchV1Api()

    def owner_uid(self, owner_name: str) -> str:
        owner = self._core.read_namespaced_config_map(owner_name, self.namespace)
        if isinstance(owner, dict):
            uid = (owner.get("metadata") or {}).get("uid")
        else:
            uid = getattr(getattr(owner, "metadata", None), "uid", None)
        if not uid:
            raise PublicationResourceError(f"publication owner ConfigMap {owner_name!r} has no UID")
        return str(uid)

    @staticmethod
    def _is_not_found(exc: k8s_client.ApiException) -> bool:
        return bool(exc.status == 404)

    def _read_existing(self, kind: str, obj: dict[str, Any]) -> Any | None:
        name = str(obj["metadata"]["name"])
        api = self._batch if kind == "Job" else self._core
        suffix = {"ConfigMap": "config_map", "Secret": "secret", "Job": "job"}[kind]
        try:
            return getattr(api, f"read_namespaced_{suffix}")(name, self.namespace)
        except k8s_client.ApiException as exc:
            if not self._is_not_found(exc):
                raise
            return None

    def _create(self, kind: str, obj: dict[str, Any]) -> None:
        api = self._batch if kind == "Job" else self._core
        suffix = {"ConfigMap": "config_map", "Secret": "secret", "Job": "job"}[kind]
        getattr(api, f"create_namespaced_{suffix}")(self.namespace, body=obj)

    def apply(self, resources: PublicationResources) -> None:
        # Replace the builder's deterministic test UID with the live owner UID
        # before anything reaches the apiserver. The owner object is Helm-owned,
        # so uninstall garbage-collects a worker crash's leftovers.
        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        existing = {str(obj["kind"]): self._read_existing(str(obj["kind"]), obj) for obj in objects}
        # Validate every collision before making any mutation. This prevents a
        # matching label on a hostile or stale object from authorizing partial
        # adoption. Reads are exact-name GETs; publication RBAC needs no Secret
        # list permission.
        config_map_needs_replace = False
        for obj in objects:
            kind = str(obj["kind"])
            if existing[kind] is not None:
                try:
                    validate_adopted_resource(
                        kind,
                        obj,
                        existing[kind],
                        # A stale immutable Secret is replaced by UID below when
                        # no Job exists, so reading/comparing credential bytes is
                        # unnecessary in that recovery shape.
                        compare_secret_value=not (kind == "Secret" and existing["Job"] is None),
                    )
                except PublicationScriptMismatch:
                    if kind != "ConfigMap" or existing["Job"] is not None:
                        raise
                    config_map_needs_replace = True

        config_map, secret, job = objects
        if config_map_needs_replace:
            serialized_config_map = _as_serialized_mapping(existing["ConfigMap"])
            config_map_uid = (serialized_config_map.get("metadata") or {}).get("uid")
            if not config_map_uid:
                raise PublicationResourceError(
                    f"refusing to replace ConfigMap {resources.names.config_map!r} "
                    "without a stable UID"
                )
            self._core.delete_namespaced_config_map(
                resources.names.config_map,
                self.namespace,
                body=cast(
                    k8s_client.V1DeleteOptions,
                    {"preconditions": {"uid": config_map_uid}},
                ),
            )
            existing["ConfigMap"] = None
        if existing["ConfigMap"] is None:
            self._create("ConfigMap", config_map)

        if existing["Secret"] is not None and existing["Job"] is None:
            # A finished Job may be removed by its TTL while its immutable
            # credential Secret survives a worker crash. Replace by UID before
            # starting another Job; never silently reuse unknown credential
            # bytes with a newly redeemed installation token.
            serialized_secret = _as_serialized_mapping(existing["Secret"])
            secret_uid = (serialized_secret.get("metadata") or {}).get("uid")
            if not secret_uid:
                raise PublicationResourceError(
                    f"refusing to replace Secret {resources.names.secret!r} without a stable UID"
                )
            self._core.delete_namespaced_secret(
                resources.names.secret,
                self.namespace,
                body=cast(
                    k8s_client.V1DeleteOptions,
                    {"preconditions": {"uid": secret_uid}},
                ),
            )
            existing["Secret"] = None
        if existing["Secret"] is None:
            self._create("Secret", secret)
        if existing["Job"] is None:
            self._create("Job", job)

    def validate_existing(self, resources: PublicationResources) -> None:
        """Validate an in-flight deterministic resource set without mutation."""

        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        for obj in objects:
            kind = str(obj["kind"])
            observed = self._read_existing(kind, obj)
            if observed is None:
                raise PublicationResourceError(
                    f"in-flight publication is missing deterministic {kind}"
                )
            validate_adopted_resource(
                kind,
                obj,
                observed,
                compare_secret_value=kind != "Secret",
            )

    def validate_existing_prepare(self, resources: PublicationResources) -> None:
        """Validate an existing prepare Job across an immutable publish.sh upgrade.

        Everything stays exact: owner and metadata contract, patch bytes,
        ConfigMap keys other than publish.sh, Secret shape and the whole Job
        spec. Only a ConfigMap carrying an older Curie publish.sh is allowed;
        an existing prepare Job already references that immutable ConfigMap,
        and the later push Job reconstructs the commit and checks the stored
        merge SHA before pushing.
        """

        owner_name = resources.config_map["metadata"]["ownerReferences"][0]["name"]
        live_uid = self.owner_uid(str(owner_name))
        objects = [
            copy.deepcopy(resources.config_map),
            copy.deepcopy(resources.secret),
            copy.deepcopy(resources.job),
        ]
        for obj in objects:
            obj["metadata"]["ownerReferences"][0]["uid"] = live_uid
        for obj in objects:
            kind = str(obj["kind"])
            observed = self._read_existing(kind, obj)
            if observed is None:
                raise PublicationResourceError(
                    f"in-flight publication is missing deterministic {kind}"
                )
            try:
                validate_adopted_resource(
                    kind,
                    obj,
                    observed,
                    compare_secret_value=kind != "Secret",
                )
            except PublicationScriptMismatch:
                if kind != "ConfigMap":
                    raise

    def observe(self, job_name: str) -> PublicationJobObservation:
        # Local import avoids a module import cycle: publication_loop owns the
        # neutral observation DTO while this module owns Kubernetes shapes.
        from .publication_loop import PublicationJobObservation

        try:
            job = self._batch.read_namespaced_job(job_name, self.namespace)
        except k8s_client.ApiException as exc:
            if self._is_not_found(exc):
                return PublicationJobObservation(
                    phase="pending",
                    commit_sha=None,
                    logs="",
                    error=None,
                    exists=False,
                )
            raise
        metadata = job.get("metadata") if isinstance(job, dict) else getattr(job, "metadata", None)
        job_uid = (
            metadata.get("uid") if isinstance(metadata, dict) else getattr(metadata, "uid", None)
        )
        if not job_uid:
            raise PublicationResourceError(f"publication Job {job_name!r} has no stable UID")
        status = job.get("status") if isinstance(job, dict) else getattr(job, "status", None)

        def status_value(name: str, default: Any = None) -> Any:
            if isinstance(status, dict):
                return status.get(name, default)
            return getattr(status, name, default)

        phase = "running"
        error: str | None = None
        if status_value("succeeded", 0):
            phase = "succeeded"
        elif status_value("failed", 0):
            phase = "failed"
            conditions = status_value("conditions", []) or []
            seen_condition_texts: set[str] = set()
            condition_text_parts = []
            for condition in conditions:
                if _field(condition, "status") != "True":
                    continue
                text = ": ".join(
                    part
                    for part in (
                        str(_field(condition, "reason") or ""),
                        str(_field(condition, "message") or ""),
                    )
                    if part
                )
                if text and text not in seen_condition_texts:
                    seen_condition_texts.add(text)
                    condition_text_parts.append(text)
            condition_text = "; ".join(condition_text_parts)

        logs = ""
        selected: Any = None
        logs_read = False
        try:
            pods = self._core.list_namespaced_pod(
                self.namespace, label_selector=f"job-name={job_name}"
            )
            items = (
                pods.get("items") if isinstance(pods, dict) else getattr(pods, "items", None)
            ) or []
            owned = []
            for pod in items:
                pod_metadata = (
                    pod.get("metadata") if isinstance(pod, dict) else getattr(pod, "metadata", None)
                )
                references = (
                    pod_metadata.get("ownerReferences", [])
                    if isinstance(pod_metadata, dict)
                    else getattr(pod_metadata, "owner_references", None) or []
                )
                if any(
                    (reference.get("kind") == "Job" and str(reference.get("uid")) == str(job_uid))
                    if isinstance(reference, dict)
                    else (
                        getattr(reference, "kind", None) == "Job"
                        and str(getattr(reference, "uid", None)) == str(job_uid)
                    )
                    for reference in references
                ):
                    owned.append(pod)
            if owned:
                owned.sort(
                    key=lambda pod: str(
                        (pod.get("metadata") or {}).get("name")
                        if isinstance(pod, dict)
                        else getattr(getattr(pod, "metadata", None), "name", "")
                    )
                )
                selected = owned[0]
                selected_metadata = (
                    selected.get("metadata")
                    if isinstance(selected, dict)
                    else getattr(selected, "metadata", None)
                )
                pod_name = str(
                    selected_metadata.get("name")
                    if isinstance(selected_metadata, dict)
                    else getattr(selected_metadata, "name", "")
                )
                if not pod_name:
                    raise PublicationResourceError(
                        f"publication Job {job_name!r} owns a pod without a name"
                    )
                raw_log = self._core.read_namespaced_pod_log(
                    pod_name,
                    self.namespace,
                    tail_lines=200,
                    limit_bytes=65_536,
                    _preload_content=False,
                )
                data = getattr(raw_log, "data", raw_log)
                logs = (
                    data.decode("utf-8", errors="replace") if isinstance(data, bytes) else str(data)
                )
                logs = _redact(logs)
                logs_read = True
        except k8s_client.ApiException as exc:
            if exc.status not in (400, 404):
                raise
        if phase == "failed":
            parts = [condition_text] if condition_text else []
            statuses = _field(_field(selected, "status"), "containerStatuses", "container_statuses")
            for container in statuses or []:
                terminated = _field(_field(container, "state"), "terminated")
                if terminated is None:
                    continue
                exit_code = _field(terminated, "exitCode", "exit_code")
                reason = _field(terminated, "reason")
                parts.append(
                    "container exited"
                    + (f" ({reason})" if reason else "")
                    + (f" with exit code {exit_code}" if exit_code is not None else "")
                )
            if logs_read:
                # Keep the tail: git and shell failures print their cause last.
                meaningful = [
                    line.strip()
                    for line in logs.splitlines()
                    if line.strip() and not _MARKER_LOG_LINE.match(line.strip())
                ]
                if meaningful:
                    parts.append("; ".join(meaningful[-5:]))
            else:
                parts.append("pod logs were unavailable")
            error = _redact("; ".join(parts) or "publication Job failed")
            if len(error) > _MAX_JOB_ERROR:
                # Truncate after redaction; keep the head (reason) and the log tail.
                head = _MAX_JOB_ERROR // 3
                tail = _MAX_JOB_ERROR - head - len(" ... ")
                error = error[:head] + " ... " + error[-tail:]
        commit_match = re.search(r"^CURIE_COMMIT_SHA=([0-9a-f]{40,64})$", logs, re.MULTILINE)
        return PublicationJobObservation(
            phase=phase,
            commit_sha=commit_match.group(1) if commit_match else None,
            adopted_revision_id=marker_adopted_revision(logs),
            logs=logs,
            error=error,
            transport=job_transport(job),
            job_uid=str(job_uid),
        )

    def rejected_job_quiescent(self, job_name: str, job_uid: str) -> bool:
        def terminal(job: Any) -> bool:
            return _field(_field(job, "metadata"), "uid") == job_uid and any(
                _field(condition, "type") in {"Complete", "Failed"}
                and _field(condition, "status") in ("True", True)
                for condition in _field(_field(job, "status"), "conditions") or []
            )

        if not job_uid:
            return False
        try:
            if not terminal(self._batch.read_namespaced_job(job_name, self.namespace)):
                return False
            inventory = self._core.list_namespaced_pod(self.namespace)
            metadata = _field(inventory, "metadata")
            if _field(metadata, "continue", "_continue") or _field(
                metadata, "remainingItemCount", "remaining_item_count"
            ) not in (None, 0):
                return False
            pods = _field(inventory, "items")
            if not isinstance(pods, list):
                return False
            for pod in pods:
                pod_metadata = _field(pod, "metadata")
                if pod_metadata is None:
                    return False
                references = _field(pod_metadata, "ownerReferences", "owner_references") or []
                owned = False
                for reference in references:
                    if _field(reference, "kind") != "Job":
                        continue
                    uid = _field(reference, "uid")
                    if _field(reference, "name") == job_name and uid != job_uid:
                        return False
                    owned |= uid == job_uid
                if not owned:
                    continue
                status, spec = _field(pod, "status"), _field(pod, "spec")
                if _field(status, "phase") not in {"Succeeded", "Failed"} or spec is None:
                    return False
                for declared_key, status_key, status_attr in (
                    ("containers", "containerStatuses", "container_statuses"),
                    ("initContainers", "initContainerStatuses", "init_container_statuses"),
                    (
                        "ephemeralContainers",
                        "ephemeralContainerStatuses",
                        "ephemeral_container_statuses",
                    ),
                ):
                    declared_attr = {
                        "initContainers": "init_containers",
                        "ephemeralContainers": "ephemeral_containers",
                    }.get(declared_key, declared_key)
                    declared = _field(spec, declared_key, declared_attr) or []
                    statuses = _field(status, status_key, status_attr) or []
                    if declared_key == "containers" and not declared:
                        return False
                    names = [_field(container, "name") for container in declared]
                    observed_names = [_field(container, "name") for container in statuses]
                    if (
                        any(not isinstance(name, str) or not name for name in names)
                        or len(set(names)) != len(names)
                        or len(statuses) != len(names)
                        or set(observed_names) != set(names)
                    ):
                        return False
                    for container in statuses:
                        state = _field(container, "state")
                        terminated = _field(state, "terminated")
                        exit_code = _field(terminated, "exitCode", "exit_code")
                        if (
                            terminated is None
                            or type(exit_code) is not int
                            or _field(state, "running") is not None
                            or _field(state, "waiting") is not None
                        ):
                            return False
            return terminal(self._batch.read_namespaced_job(job_name, self.namespace))
        except Exception:  # noqa: BLE001 - incomplete control-plane proof is never authority
            return False

    def cleanup_credentials(self, names: PublicationResourceNames) -> None:
        try:
            self._core.delete_namespaced_secret(names.secret, self.namespace)
        except k8s_client.ApiException as exc:
            if not self._is_not_found(exc):
                raise

    def cleanup_terminal(self, names: PublicationResourceNames) -> None:
        operations: tuple[tuple[Any, str, dict[str, Any]], ...] = (
            (self._batch.delete_namespaced_job, names.job, {"propagation_policy": "Background"}),
            (self._core.delete_namespaced_config_map, names.config_map, {}),
        )
        for delete, name, kwargs in operations:
            try:
                delete(name, self.namespace, **kwargs)
            except k8s_client.ApiException as exc:
                if not self._is_not_found(exc):
                    raise
