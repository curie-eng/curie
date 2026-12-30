#!/usr/bin/env python3
"""Recording external process boundary; never claims a real Kubernetes run."""

import copy
import json
import os
import sys
import time
from pathlib import Path


def read_chart_extract_image():
    """Read the one scalar extract image without adding a YAML dependency."""
    values = []
    for line in (Path.cwd() / "charts/curie/values.yaml").read_text().splitlines():
        stripped = line.strip()
        if not stripped.startswith("extractImage:"):
            continue
        value = stripped.partition(":")[2].partition("#")[0].strip()
        if len(value) >= 2 and value[0] in "\"'" and value[-1] == value[0]:
            value = value[1:-1]
        if not value:
            raise RuntimeError("chart extractImage must be a nonempty scalar")
        values.append(value)
    if len(values) != 1:
        raise RuntimeError("chart must declare exactly one extractImage scalar")
    return values[0]


root = Path(os.environ["CONVERGENCE_DRIVER_ROOT"])
scenario = os.environ["CONVERGENCE_DRIVER_SCENARIO"]
program = Path(sys.argv[0]).name
args = sys.argv[1:]
chart_extract_image = (
    read_chart_extract_image() if scenario.startswith("chart-default-alias") else None
)
with (root / "calls.jsonl").open("a") as calls:
    calls.write(json.dumps([program, *args]) + "\n")

mixed = json.loads((root / "mixed-rollout.json").read_text())
deployment = copy.deepcopy(mixed)
deployment["status"].update(replicas=1, unavailableReplicas=0)
deployment["status"]["conditions"] = [{"type": "Available", "status": "True"}]
statefulset = copy.deepcopy(deployment)
statefulset["kind"] = "StatefulSet"
statefulset["metadata"]["name"] = "acme-bot-valkey"
statefulset["spec"]["selector"]["matchLabels"]["component"] = "valkey"
statefulset["spec"]["template"]["spec"]["containers"] = [{"name": "valkey", "image": "valkey:8"}]
statefulset["status"].update(currentRevision="current", updateRevision="current")
if scenario == "foreign-hook":
    statefulset["metadata"]["namespace"] = "another-managed-namespace"
# Containerd may report a config digest in ContainerStatus.image even though
# imageID names the requested repository manifest digest. Observed on the real
# September 2026 cluster run; Kubernetes allows runtime-resolved image spellings:
# https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/#ContainerStatus
pinned_image = "acme-postgres:16@sha256:" + "a" * 64
pinned_id = "docker.io/library/acme-postgres@sha256:" + "a" * 64
if scenario.startswith("pinned-"):
    statefulset["spec"]["template"]["spec"]["containers"][0]["image"] = pinned_image
    deployment["spec"]["template"]["spec"]["initContainers"] = [
        {"name": "wait-for-postgres", "image": pinned_image}
    ]
alias_image = "example.com/custom-api:sibling"
alias_id = "example.com/imported-api@sha256:" + "d" * 64
# Observed 2026-09-09 on k3s/containerd: shorter kubelet aliases of the same
# repo digest. Live Node.status.images may omit BusyBox (50 image cap) or list
# tag, shorter alias, and digest as three separate names arrays.
# https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
busybox_id = (
    "docker.io/library/busybox@sha256:"
    "73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
)
clickhouse_id = (
    "docker.io/clickhouse/clickhouse-server@sha256:"
    "8a790dd3468db22b1d4e7b18a176f378ff5ff6053b9c48dd4ea1fa71a24c5ba6"
)
prewarm = None
if scenario.startswith("chart-default-alias"):
    deployment["spec"]["template"]["spec"]["initContainers"] = [
        {"name": "extract", "image": chart_extract_image}
    ]
    prewarm = copy.deepcopy(deployment)
    prewarm["kind"] = "DaemonSet"
    prewarm["metadata"]["name"] = "acme-bot-runner-prewarm"
    prewarm["spec"]["selector"]["matchLabels"]["component"] = "runner-prewarm"
    prewarm["spec"]["template"]["spec"].pop("initContainers", None)
    prewarm["spec"]["template"]["spec"]["containers"] = [
        {"name": "prewarm-bundle-extract", "image": chart_extract_image}
    ]
    prewarm["status"] = {
        "observedGeneration": prewarm["metadata"]["generation"],
        "desiredNumberScheduled": 1,
        "updatedNumberScheduled": 1,
        "numberReady": 1,
        "currentNumberScheduled": 1,
        "numberUnavailable": 0,
    }
elif scenario.startswith("alias-shorter"):
    deployment["spec"]["template"]["spec"]["containers"][0]["image"] = "busybox:1.36.1"
    deployment["spec"]["template"]["spec"]["initContainers"] = [
        {"name": "extract", "image": "busybox:1.36.1"}
    ]
    statefulset["spec"]["template"]["spec"]["containers"][0]["image"] = (
        "clickhouse/clickhouse-server:25.12.11.4"
    )
elif scenario.startswith("alias-"):
    deployment["spec"]["template"]["spec"]["initContainers"] = [
        {"name": "init-api", "image": "example.com/custom-api:target"}
    ]
expected = [copy.deepcopy(deployment), copy.deepcopy(statefulset)]
if prewarm is not None:
    expected.append(copy.deepcopy(prewarm))
for item in expected:
    item.pop("status", None)
    item["metadata"].pop("generation", None)

if scenario == "empty-target":
    expected = []


def emit(value):
    print(json.dumps(value))
    sys.exit(0)


if program == "helm":
    if args[0] == "history":
        if (root / "helm-applied").exists():
            emit([{"revision": 1, "status": "deployed"}])
        print("Error: release: not found", file=sys.stderr)
        sys.exit(1)
    if args[:2] == ["get", "values"]:
        emit({"security": {"allowDevDefaults": True}, "agentSandbox": {"deploy": False}})
    if args[:2] == ["get", "manifest"]:
        # JSON documents are YAML documents too; no optional YAML dependency.
        print("\n---\n".join(json.dumps(item) for item in expected))
        sys.exit(0)
    if args[0] == "status":
        if "json" in args:
            # A non-terminal unconverged scenario would keep `cluster up` polling
            # for its full 300 second wait; hanging the second observation ends
            # it through the bounded read with the first observation's reasons.
            if scenario in ["degraded-then-hung", "surplus", "evicted-terminating"]:
                counter = root / "status-observations"
                count = int(counter.read_text()) + 1 if counter.exists() else 1
                counter.write_text(str(count))
                if count >= 3:
                    (root / "hung-pid").write_text(str(os.getpid()))
                    time.sleep(30)
            if scenario == "hung-read":
                (root / "hung-pid").write_text(str(os.getpid()))
                time.sleep(30)
            hooks = []
            info = {"status": "failed" if scenario == "release-failed" else "deployed"}
            if scenario in [
                "hook-failed",
                "helm-hook-fails",
                "foreign-hook",
                "stale-hook-job",
                "current-hook-job",
                "stale-job-last-run-failed",
            ]:
                hook_name = (
                    "acme-bot-upgrade-drain"
                    if scenario
                    in ["stale-hook-job", "current-hook-job", "stale-job-last-run-failed"]
                    else "acme-bot-migrate"
                )
                hook = {
                    "name": hook_name,
                    "kind": "Job",
                    "events": ["pre-upgrade"],
                    "manifest": json.dumps(
                        {
                            "kind": "Job",
                            "metadata": {
                                "name": hook_name,
                                "namespace": "convergence-test",
                            },
                        }
                    ),
                }
                if scenario == "foreign-hook":
                    hook["last_run"] = {"phase": "Succeeded"}
                elif scenario in ["hook-failed", "helm-hook-fails", "stale-job-last-run-failed"]:
                    hook["last_run"] = {"phase": "Failed"}
                hooks = [hook]
            if scenario in ["stale-hook-job", "current-hook-job", "stale-job-last-run-failed"]:
                # Helm v3 status JSON marshals pkg/time.Time as RFC3339Nano.
                # https://github.com/helm/helm/blob/v3.20.0/pkg/time/time.go
                info["last_deployed"] = (
                    "2026-09-21T12:00:00.217175126Z"
                    if scenario == "current-hook-job"
                    else "2026-09-21T12:00:00Z"
                )
            emit(
                {
                    "version": 2,
                    "info": info,
                    "hooks": hooks,
                }
            )
        print("STATUS: deployed\nREVISION: 2")
        sys.exit(0)
    if args[0] == "template":
        if "--show-only" in args:
            print(
                "Error: could not find template "
                + args[args.index("--show-only") + 1]
                + " in chart",
                file=sys.stderr,
            )
            sys.exit(1)
        emit(deployment)
    if args[0] == "upgrade":
        if scenario == "helm-hook-fails":
            print("Error: pre-upgrade hook failed", file=sys.stderr)
            sys.exit(1)
        if scenario in [
            "chart-default-alias-missing-image-id",
            "chart-default-alias-wrong-digest",
        ]:
            print("Error: recorded install did not converge", file=sys.stderr)
            sys.exit(1)
        (root / "helm-applied").touch()
        print("Release accepted")
        sys.exit(0)
    if args[:2] == ["show", "chart"]:
        print("name: curie\nversion: 0.8.5\nappVersion: 0.8.5")
        sys.exit(0)

if program == "kubectl":
    # One injected read outcome, written by a test into the fixture root.
    fault_file = root / "read-fault"
    read_fault = fault_file.read_text() if fault_file.exists() else ""
    if args[:2] == ["get", "node"]:
        if read_fault == "node-denied":
            print("Forbidden", file=sys.stderr)
            sys.exit(1)
        if read_fault == "node-malformed":
            print("not json")
            sys.exit(0)
        if scenario == "evicted-old-image-gone-node":
            print(
                'Error from server (NotFound): nodes "' + args[2] + '" not found',
                file=sys.stderr,
            )
            sys.exit(1)
        if scenario == "alias-forbidden":
            print("Forbidden PRIVATE_MESSAGE_SENTINEL", file=sys.stderr)
            sys.exit(1)
        names = ["example.com/custom-api:target", alias_image, alias_id]
        images = [{"names": names}]
        if scenario == "alias-split-entry":
            images = [{"names": names[:2]}, {"names": names[2:]}]
        if scenario == "alias-ambiguous":
            images.append({"names": [names[0], "example.com/imported-api@sha256:" + "e" * 64]})
        if scenario == "alias-reimported-same-digest":
            # Observed on kind/containerd 1.7: ctr import --digests names a
            # digest import-<UTC date>@<digest>, so a reload after midnight
            # adds a second digest name for the same image to the one entry.
            images = [{"names": names + ["docker.io/library/import-2026-11-20@sha256:" + "d" * 64]}]
        if scenario == "alias-same-entry-two-digests":
            images = [{"names": names + ["example.com/imported-api@sha256:" + "e" * 64]}]
        if scenario == "alias-missing-entry":
            images = []
        if scenario == "alias-no-reported-alias":
            images = [{"names": [names[0], names[2]]}]
        if scenario.startswith("chart-default-alias"):
            images = [{"names": ["docker.io/library/unrelated:1"]}]
        elif scenario.startswith("alias-shorter"):
            busybox_alias = "docker.io/library/busybox:1.36"
            clickhouse_alias = "docker.io/clickhouse/clickhouse-server:25.12"
            images = [
                {"names": ["docker.io/library/busybox:1.36.1", busybox_id]},
                {"names": [busybox_alias, busybox_id]},
                {"names": ["docker.io/clickhouse/clickhouse-server:25.12.11.4", clickhouse_id]},
                {"names": [clickhouse_alias, clickhouse_id]},
            ]
            if scenario in [
                "alias-shorter-omitted",
                "alias-shorter-omitted-missing",
                "alias-shorter-omitted-opaque",
            ]:
                # Live k3s Node.status.images cap omits BusyBox and ClickHouse.
                # https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
                images = [{"names": ["docker.io/library/unrelated:1"]}]
            if scenario.startswith("alias-shorter-truncated"):
                # #3352: kubelet reports only the largest nodeStatusMaxImages
                # (default 50) entries, so a long-lived node omits ClickHouse
                # and BusyBox from a full inventory.
                # https://kubernetes.io/docs/reference/config-api/kubelet-config.v1beta1/
                images = [
                    {
                        "names": [
                            f"docker.io/library/unrelated-{index}:1",
                            f"docker.io/library/unrelated-{index}@sha256:" + f"{index:064x}",
                        ]
                    }
                    for index in range(50)
                ]
            if scenario == "alias-shorter-separate-digest":
                images = [
                    {"names": ["docker.io/library/busybox:1.36.1"]},
                    {"names": [busybox_alias]},
                    {"names": [busybox_id]},
                    {"names": ["docker.io/clickhouse/clickhouse-server:25.12.11.4"]},
                    {"names": [clickhouse_alias]},
                    {"names": [clickhouse_id]},
                ]
            if scenario == "alias-shorter-missing":
                images = [
                    {"names": ["docker.io/library/busybox:1.36.1", busybox_alias]},
                    {
                        "names": [
                            "docker.io/clickhouse/clickhouse-server:25.12.11.4",
                            clickhouse_alias,
                        ]
                    },
                ]
            if scenario == "alias-shorter-wrong-digest":
                images = [
                    {
                        "names": [
                            "docker.io/library/busybox:1.36.1",
                            "docker.io/library/busybox@sha256:" + "a" * 64,
                        ]
                    },
                    {"names": [busybox_alias, "docker.io/library/busybox@sha256:" + "a" * 64]},
                    {
                        "names": [
                            "docker.io/clickhouse/clickhouse-server:25.12.11.4",
                            "docker.io/clickhouse/clickhouse-server@sha256:" + "b" * 64,
                        ]
                    },
                    {
                        "names": [
                            clickhouse_alias,
                            "docker.io/clickhouse/clickhouse-server@sha256:" + "b" * 64,
                        ]
                    },
                ]
        emit(
            {
                "kind": "Node",
                "metadata": {
                    "name": "acme-other-node"
                    if scenario == "alias-wrong-node" or read_fault == "node-mismatch"
                    else args[2]
                },
                "status": {"images": images},
            }
        )
    if len(args) >= 3 and args[:2] in (["get", "namespace"], ["get", "namespaces"]):
        namespace = args[2]
        labels = {}
        if namespace == "convergence-test":
            labels = {
                "curietech.ai/created-by": "acme-bot",
                "curietech.ai/created-in": "convergence-test",
            }
        emit(
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {
                    "name": namespace,
                    "labels": labels,
                    "uid": "uid-" + namespace,
                    "resourceVersion": "17",
                },
            }
        )
    if "config" in args:
        print("https://127.0.0.1:6443")
        sys.exit(0)
    if "label" in args:
        sys.exit(0)
    if "nodes" in args:
        # Advisory capacity reads use NodeList, not workload convergence data.
        # https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/
        emit(
            {
                "apiVersion": "v1",
                "kind": "NodeList",
                "items": [
                    {
                        "metadata": {"name": "acme-capacity-node"},
                        "spec": {},
                        "status": {
                            "allocatable": {"cpu": "64", "memory": "128Gi"},
                            "conditions": [{"type": "Ready", "status": "True"}],
                        },
                    }
                ],
            }
        )
    if any(
        a in args
        for a in ["service", "services", "svc", "priorityclass", "priorityclasses"]
    ):
        emit({"items": []})
    if scenario == "mixed":
        deployment = mixed
    if scenario == "stale-generation":
        deployment["status"]["observedGeneration"] = 1
    if scenario == "updated-short":
        deployment["status"]["updatedReplicas"] = 0
    if scenario == "ready-short":
        deployment["status"]["readyReplicas"] = 0
    if scenario == "unavailable":
        deployment["status"]["unavailableReplicas"] = 1
    if scenario == "statefulset-old":
        statefulset["status"]["currentRevision"] = "old"
    if scenario == "target-drift":
        deployment["spec"]["template"]["spec"]["containers"][0]["image"] = (
            "example.com/custom-api:other"
        )
    if scenario == "converges-later":
        counter = root / "observations"
        count = int(counter.read_text()) if counter.exists() else 0
        if any("deployment" in arg for arg in args):
            count += 1
            counter.write_text(str(count))
        if count <= 1:
            deployment["status"]["observedGeneration"] = 1

    if scenario in ["scaled", "scaled-surplus"]:
        deployment["spec"]["replicas"] = 3
        deployment["status"].update(replicas=3, readyReplicas=3, updatedReplicas=3)
    workloads = [deployment, statefulset]
    if prewarm is not None:
        workloads.append(prewarm)
    pods = []
    for workload in workloads:
        containers = copy.deepcopy(workload["spec"]["template"]["spec"]["containers"])
        statuses = [
            {
                "name": c["name"],
                "image": "docker.io/library/valkey:8" if c["name"] == "valkey" else c["image"],
                "imageID": "containerd://sha256:example",
                "ready": True,
                "state": {"running": {}},
            }
            for c in containers
        ]
        pods.append(
            {
                "kind": "Pod",
                "metadata": {
                    "name": workload["metadata"]["name"] + "-new",
                    "namespace": workload["metadata"]["namespace"],
                    "labels": workload["spec"]["selector"]["matchLabels"],
                },
                "spec": {"containers": containers},
                "status": {"phase": "Running", "containerStatuses": statuses},
            }
        )
    if scenario.startswith("pinned-"):
        pods[0]["spec"]["initContainers"] = copy.deepcopy(
            deployment["spec"]["template"]["spec"]["initContainers"]
        )
        pods[0]["status"]["initContainerStatuses"] = [
            {
                "name": "wait-for-postgres",
                "image": "sha256:" + "c" * 64,
                "imageID": pinned_id,
                "ready": True,
                "state": {"terminated": {"exitCode": 0, "reason": "Completed"}},
            }
        ]
        pods[1]["status"]["containerStatuses"][0].update(
            image="sha256:" + "c" * 64, imageID=pinned_id
        )
        pinned_statuses = [
            pods[0]["status"]["initContainerStatuses"][0],
            pods[1]["status"]["containerStatuses"][0],
        ]
        if scenario == "pinned-pullable":
            for status in pinned_statuses:
                status["imageID"] = "docker-pullable://" + pinned_id
        if scenario == "pinned-wrong-digest":
            for status in pinned_statuses:
                status["image"] = pinned_image  # Name alone cannot override a wrong digest.
                status["imageID"] = pinned_id.replace("a" * 64, "b" * 64)
        if scenario == "pinned-wrong-repository":
            for status in pinned_statuses:
                status["imageID"] = pinned_id.replace("acme-postgres", "other-postgres")
        if scenario == "pinned-opaque-id":
            for status in pinned_statuses:
                status["imageID"] = "containerd://sha256:" + "c" * 64
        if scenario == "pinned-pod-drift":
            pods[1]["spec"]["containers"][0]["image"] = pinned_image.replace("a" * 64, "b" * 64)
        if scenario == "pinned-init-failed":
            pinned_statuses[0]["state"]["terminated"]["exitCode"] = 1
    if scenario.startswith("chart-default-alias"):
        prewarm_pod = next(
            pod for pod in pods if pod["metadata"]["name"] == "acme-bot-runner-prewarm-new"
        )
        image_id = busybox_id
        if scenario == "chart-default-alias-missing-image-id":
            image_id = ""
        if scenario == "chart-default-alias-wrong-digest":
            image_id = "docker.io/library/busybox@sha256:" + "a" * 64
        pods[0]["spec"]["nodeName"] = "acme-node"
        pods[0]["spec"]["initContainers"] = copy.deepcopy(
            deployment["spec"]["template"]["spec"]["initContainers"]
        )
        pods[0]["status"]["initContainerStatuses"] = [
            {
                "name": "extract",
                "image": "docker.io/library/busybox:1.36",
                "imageID": image_id,
                "state": {"terminated": {"exitCode": 0}},
            }
        ]
        prewarm_pod["spec"]["nodeName"] = "acme-node"
        prewarm_pod["status"]["containerStatuses"][0].update(
            image="docker.io/library/busybox:1.36", imageID=image_id
        )
    elif scenario.startswith("alias-shorter"):
        pods[0]["spec"]["nodeName"] = "acme-node"
        pods[1]["spec"]["nodeName"] = (
            "acme-node-b" if scenario == "alias-shorter-two-nodes" else "acme-node"
        )
        pods[0]["status"]["containerStatuses"][0].update(
            image="docker.io/library/busybox:1.36", imageID=busybox_id
        )
        pods[0]["spec"]["initContainers"] = copy.deepcopy(
            deployment["spec"]["template"]["spec"]["initContainers"]
        )
        pods[0]["status"]["initContainerStatuses"] = [
            {
                "name": "extract",
                "image": "docker.io/library/busybox:1.36",
                "imageID": busybox_id,
                "state": {"terminated": {"exitCode": 0}},
            }
        ]
        pods[1]["status"]["containerStatuses"][0].update(
            image="docker.io/clickhouse/clickhouse-server:25.12", imageID=clickhouse_id
        )
        if scenario == "alias-shorter-omitted-missing":
            pods[0]["status"]["containerStatuses"][0]["imageID"] = ""
            pods[0]["status"]["initContainerStatuses"][0]["imageID"] = ""
            pods[1]["status"]["containerStatuses"][0]["imageID"] = ""
        if scenario == "alias-shorter-truncated-wrong-repository":
            pods[1]["status"]["containerStatuses"][0]["imageID"] = clickhouse_id.replace(
                "clickhouse-server", "other-server"
            )
        if scenario == "alias-shorter-truncated-opaque":
            pods[1]["status"]["containerStatuses"][0]["imageID"] = "containerd://sha256:" + "c" * 64
        if scenario == "alias-shorter-omitted-opaque":
            # Opaque runtime id is not a repository digest.
            # https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/#ContainerStatus
            opaque_id = "containerd://sha256:" + "c" * 64
            pods[0]["status"]["containerStatuses"][0]["imageID"] = opaque_id
            pods[0]["status"]["initContainerStatuses"][0]["imageID"] = opaque_id
            pods[1]["status"]["containerStatuses"][0]["imageID"] = opaque_id
    elif scenario.startswith("alias-"):
        pods[0]["spec"]["nodeName"] = "acme-node"
        pods[0]["status"]["containerStatuses"][0].update(image=alias_image, imageID=alias_id)
        pods[0]["spec"]["initContainers"] = copy.deepcopy(
            deployment["spec"]["template"]["spec"]["initContainers"]
        )
        pods[0]["status"]["initContainerStatuses"] = [
            {
                "name": "init-api",
                "image": alias_image,
                "imageID": alias_id,
                "state": {"terminated": {"exitCode": 0}},
            }
        ]
        if scenario == "alias-wrong-digest":
            pods[0]["status"]["containerStatuses"][0]["imageID"] = alias_id.replace(
                "d" * 64, "e" * 64
            )
        if scenario == "alias-wrong-repository":
            pods[0]["status"]["containerStatuses"][0]["imageID"] = alias_id.replace(
                "imported-api", "other-api"
            )
        if scenario == "alias-opaque-id":
            pods[0]["status"]["containerStatuses"][0]["imageID"] = "containerd://sha256:" + "d" * 64
        if scenario == "alias-pod-drift":
            pods[0]["spec"]["containers"][0]["image"] = "example.com/custom-api:old"
        if scenario == "alias-init-failed":
            pods[0]["status"]["initContainerStatuses"][0]["state"]["terminated"]["exitCode"] = 1
    if scenario in ["healthy-sidecar", "unready-sidecar"]:
        pods[0]["spec"]["containers"].append(
            {"name": "mesh-proxy", "image": "example.com/proxy:custom"}
        )
        pods[0]["status"]["containerStatuses"].append(
            {"name": "mesh-proxy", "ready": scenario == "healthy-sidecar", "state": {"running": {}}}
        )
    if scenario in ["scaled", "scaled-surplus"]:
        for index in range(2 if scenario == "scaled" else 3):
            pod = copy.deepcopy(pods[0])
            pod["metadata"]["name"] = "acme-bot-api-scaled-" + str(index)
            pods.append(pod)
    if scenario in ["mixed", "surplus"]:
        old = copy.deepcopy(pods[0])
        old["metadata"]["name"] = "acme-bot-api-old"
        old["spec"]["containers"][0]["image"] = "example.com/custom-api:old"
        old["status"]["containerStatuses"][0]["image"] = "example.com/custom-api:old"
        pods.append(old)
    if scenario in [
        "evicted-succeeded",
        "evicted-failed",
        "evicted-terminating",
        "evicted-old-image-gone-node",
    ]:
        # #4496: kubelet-initiated termination leaves the pod object behind and
        # its ReplicaSet never deletes it. Observed 2026-10-12 after a k3s node
        # ephemeral-storage eviction: Succeeded pods (container terminated
        # Completed, exit 0, restartCount 0, DisruptionTarget=True reason
        # TerminationByKubelet) and Failed pods with reason Evicted, beside
        # healthy Running replacements. The Deployment status stays 1/1 because
        # the controller counts active pods only.
        # https://kubernetes.io/docs/concepts/workloads/pods/disruptions/#pod-disruption-conditions
        # https://kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/
        evicted = copy.deepcopy(pods[0])
        evicted["metadata"]["name"] = "acme-bot-api-evicted"
        disruption = {
            "type": "DisruptionTarget",
            "status": "True",
            "reason": "TerminationByKubelet",
        }
        evicted["status"]["conditions"] = [disruption, {"type": "Ready", "status": "False"}]
        evicted["status"]["containerStatuses"][0].update(
            ready=False,
            restartCount=0,
            state={"terminated": {"exitCode": 0, "reason": "Completed"}},
        )
        evicted["status"]["phase"] = "Succeeded"
        if scenario == "evicted-failed":
            # The kubelet stops an evicted pod's containers (SIGKILL after the
            # grace period, exit 137) and records phase Failed, reason Evicted
            # and a free-text message naming the starved resource.
            evicted["status"].update(
                phase="Failed", reason="Evicted", message="PRIVATE_MESSAGE_SENTINEL"
            )
            evicted["status"]["containerStatuses"][0]["state"] = {
                "terminated": {"exitCode": 137, "reason": "Error"}
            }
        if scenario == "evicted-old-image-gone-node":
            # The evicted pod ran an older tagged image on a Node that has since
            # been deleted. The tag differs from the target, so reading its
            # Node would be needed if the pod counted; it must not be read.
            evicted["spec"]["nodeName"] = "acme-gone-node"
            evicted["status"]["containerStatuses"][0].update(
                image="example.com/custom-api:old",
                imageID="example.com/other-api@sha256:" + "d" * 64,
            )
        if scenario == "evicted-terminating":
            evicted["metadata"]["deletionTimestamp"] = "2026-10-12T14:56:00Z"
        pods.append(evicted)
    if scenario == "mixed":
        pods[0]["status"]["containerStatuses"][0].update(
            ready=False,
            state={
                "waiting": {"reason": "CrashLoopBackOff", "message": "PRIVATE_MESSAGE_SENTINEL"}
            },
        )
    if scenario == "degraded-then-hung":
        pods[0]["status"]["containerStatuses"][0].update(
            ready=False,
            state={
                "waiting": {"reason": "ImagePullBackOff", "message": "PRIVATE_MESSAGE_SENTINEL"}
            },
        )
    if scenario == "wrong-image":
        pods[0]["status"]["containerStatuses"][0]["image"] = "example.com/custom-api:old"
    if scenario == "missing-image-status":
        pods[0]["status"]["containerStatuses"][0]["imageID"] = ""
    if scenario == "init-failed":
        pods[0]["status"]["initContainerStatuses"] = [
            {
                "name": "migrate",
                "state": {
                    "waiting": {"reason": "CrashLoopBackOff", "message": "PRIVATE_MESSAGE_SENTINEL"}
                },
            }
        ]
    if scenario == "container-failed":
        pods[0]["status"]["containerStatuses"][0]["state"] = {
            "terminated": {
                "reason": "OOMKilled",
                "exitCode": 137,
                "message": "PRIVATE_MESSAGE_SENTINEL",
            }
        }
    if scenario == "private-pod-reason":
        pods[0]["status"]["reason"] = "PRIVATE_MESSAGE_SENTINEL"
    jobs = []
    if scenario in [
        "hook-failed",
        "helm-hook-fails",
        "foreign-hook",
        "stale-hook-job",
        "current-hook-job",
        "stale-job-last-run-failed",
    ]:
        job_name = (
            "acme-bot-upgrade-drain"
            if scenario in ["stale-hook-job", "current-hook-job", "stale-job-last-run-failed"]
            else "acme-bot-migrate"
        )
        metadata = {
            "name": job_name,
            "namespace": "another-managed-namespace"
            if scenario == "foreign-hook"
            else "convergence-test",
        }
        if scenario in ["stale-hook-job", "stale-job-last-run-failed"]:
            # Older than the current revision, matching the #2858 reproduction
            # (the leftover Job was minutes older than the new release pods).
            metadata["creationTimestamp"] = "2026-09-21T11:53:16Z"
        elif scenario == "current-hook-job":
            # Same whole second as a fractional last_deployed: must still count
            # as this revision, not as leftover.
            metadata["creationTimestamp"] = "2026-09-21T12:00:00Z"
        jobs = [
            {
                "kind": "Job",
                "metadata": metadata,
                "status": {
                    "failed": 1,
                    "conditions": [
                        {
                            "type": "Failed",
                            "status": "True",
                            "reason": "BackoffLimitExceeded",
                            "message": "PRIVATE_MESSAGE_SENTINEL",
                        }
                    ],
                },
            }
        ]
    if any(a.startswith("deployment") for a in args):
        if read_fault == "workloads-denied":
            print("Forbidden", file=sys.stderr)
            sys.exit(1)
        if read_fault == "workloads-malformed":
            print("not json")
            sys.exit(0)
        if read_fault == "workloads-no-items":
            emit({})
        if scenario == "missing-workload":
            workloads = [statefulset]
        target_namespace = args[args.index("-n") + 1]
        emit(
            {
                "items": [
                    item
                    for item in [*workloads, *pods, *jobs]
                    if item["metadata"].get("namespace", "convergence-test") == target_namespace
                ]
            }
        )
    if "pods" in args:
        emit({"items": pods})
    if "jobs" in args or any(a.startswith("job/") for a in args):
        emit({"items": jobs})
    if "statefulset" in args:
        emit({"items": []})

print("unhandled recording command: " + repr([program, *args]), file=sys.stderr)
sys.exit(64)
