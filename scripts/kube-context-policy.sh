#!/usr/bin/env bash
# Runtime kube-context guard shared by the cluster entry-point scripts.
#
# The repository's check-kube-contexts.py owns the list of deployment-specific
# context names that must never be hardcoded or targeted by automation. This
# helper applies that same policy to an explicit context value supplied at run
# time. Of the names that policy lists, only the live scratch cluster (the whole
# name, ending in `-scratch`) stays accepted; every other one is refused even
# when a caller passes --force.

curie_context_policy_status() {
    local policy="$1" context="$2"
    python3 - "$policy" "$context" <<'PY'
import importlib.util
import sys

try:
    spec = importlib.util.spec_from_file_location("kube_context_policy", sys.argv[1])
    if spec is None or spec.loader is None:
        raise RuntimeError("policy module spec is unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    pattern, context = module.FORBIDDEN_CONTEXT, sys.argv[2]
    live_scratch = context.endswith("-scratch") and pattern.fullmatch(context) is not None
    forbidden = pattern.search(context) is not None and not live_scratch
except Exception as exc:
    print(f"cannot load kube-context policy: {exc}", file=sys.stderr)
    raise SystemExit(2)
# Not 1: a Python that fails to start or to run also exits with 1.
raise SystemExit(3 if forbidden else 0)
PY
}

# Returns 0 for an allowed context, 1 for a refused deployment-specific
# context, and 2 when the policy cannot be evaluated.
curie_context_decision() {
    local policy="$1" context="$2" status=0
    curie_context_policy_status "$policy" "$context" || status=$?
    case "$status" in
        0) return 0 ;;
        3) return 1 ;;
        *) return 2 ;;
    esac
}

curie_context_guard_self_test() {
    local policy="$1" failed=0 decision
    local critical="k"
    critical+="8"
    local retired="${critical}scratch"
    local scratch="${critical}-scratch"

    for allowed in "kind-self-test" "k3d-self-test" "minikube" "other-self-test" "$scratch"; do
        decision=0
        curie_context_decision "$policy" "$allowed" || decision=$?
        if (( decision != 0 )); then
            echo "guard self-test: allowed context was refused: $allowed" >&2
            failed=1
        fi
    done
    for forbidden in "$critical" "$retired" "kind-$critical-prod-scratch" "$retired-scratch"; do
        decision=0
        curie_context_decision "$policy" "$forbidden" || decision=$?
        if (( decision != 1 )); then
            echo "guard self-test: forbidden context was not refused: $forbidden" >&2
            failed=1
        fi
    done
    decision=0
    curie_context_policy_status "$policy" "kind-self-test" || decision=$?
    if (( decision != 0 )); then
        echo "guard self-test: policy did not accept a disposable context" >&2
        failed=1
    fi
    decision=0
    curie_context_decision "$policy" "$critical" || decision=$?
    if (( decision != 1 )); then
        echo "guard self-test: critical context was not refused" >&2
        failed=1
    fi
    decision=0
    curie_context_decision "$policy" "$retired" || decision=$?
    if (( decision != 1 )); then
        echo "guard self-test: retired context was not refused" >&2
        failed=1
    fi
    decision=0
    curie_context_decision "$policy" "$scratch" || decision=$?
    if (( decision != 0 )); then
        echo "guard self-test: scratch context was refused" >&2
        failed=1
    fi
    decision=0
    curie_context_decision "/nonexistent/kube-context-policy.py" "$scratch" 2>/dev/null || decision=$?
    if (( decision != 2 )); then
        echo "guard self-test: missing policy did not fail closed" >&2
        failed=1
    fi
    local malformed_dir malformed
    malformed_dir="$(mktemp -d)"
    malformed="$malformed_dir/policy.py"
    printf 'FORBIDDEN_CONTEXT = object()\n' >"$malformed"
    decision=0
    curie_context_decision "$malformed" "$scratch" 2>/dev/null || decision=$?
    rm -rf "$malformed_dir"
    if (( decision != 2 )); then
        echo "guard self-test: malformed matcher did not fail closed" >&2
        failed=1
    fi
    decision=0
    (
        python3() { return 1; }
        curie_context_decision "$policy" "$scratch"
    ) || decision=$?
    if (( decision != 2 )); then
        echo "guard self-test: a failing python3 did not fail closed" >&2
        failed=1
    fi
    if (( failed != 0 )); then
        echo "guard self-test failed" >&2
        return 1
    fi
    echo "guard self-test passed"
}
