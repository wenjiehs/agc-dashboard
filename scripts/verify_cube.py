#!/usr/bin/env python3
"""Verify one Cube pause/restore and its Dashboard evidence in a test namespace."""

import argparse
from base64 import b64encode
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--kubeconfig", required=True)
parser.add_argument("--namespace", required=True)
parser.add_argument("--dashboard", default="http://127.0.0.1:7842")
parser.add_argument("--dashboard-password-file")
parser.add_argument("--prefix", default="dashboard-probe")
parser.add_argument("--node")
parser.add_argument("--workspace-class")
parser.add_argument("--contend-workspace", action="store_true")
parser.add_argument("--continue-contention", action="store_true")
args = parser.parse_args()
if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,32}[a-z0-9])?", args.prefix):
    parser.error("--prefix must be a short Kubernetes name")
if (args.contend_workspace or args.continue_contention) and not args.workspace_class:
    parser.error("--contend-workspace requires --workspace-class")

base = ["kubectl", "--kubeconfig", args.kubeconfig, "-n", args.namespace, "--request-timeout=12s"]
group = "agc.cloud.tencent.com/v1alpha1"
agent_label = "dashboard.agc.cloud.tencent.com/agent"
session_label = "dashboard.agc.cloud.tencent.com/session"
source_name = args.prefix + "-source"
target_name = args.prefix + "-resumed"
snapshot_name = args.prefix + "-pause"
restore_name = args.prefix + "-restore"
claim_name = args.prefix + "-workspace"
labels = {agent_label: "code-reviewer", session_label: "cube-acceptance"}


def kubectl(*commands, payload=None):
    result = subprocess.run(
        base + list(commands), input=payload, capture_output=True, text=True, timeout=16
    )
    if result.returncode:
        raise RuntimeError(f"{commands}: {result.stderr.strip()}")
    return result.stdout


def get(kind, name):
    raw = kubectl("get", kind, name, "--ignore-not-found", "-o", "json")
    return json.loads(raw) if raw else None


def create(kind, name, spec, resource_labels=labels):
    obj = {
        "apiVersion": "v1" if kind in {"Pod", "PersistentVolumeClaim"} else group,
        "kind": kind,
        "metadata": {"name": name, "labels": resource_labels},
        "spec": spec,
    }
    kubectl("create", "-f", "-", payload=json.dumps(obj))
    print(f"Created {kind}/{name}", flush=True)


def until(description, func, accept, seconds=150):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = func()
        if result is not None and accept(result):
            print(description, flush=True)
            return result
        time.sleep(2)
    raise RuntimeError(f"Timed out: {description}")


def ready(obj):
    return any(
        condition["type"] == "Ready" and condition["status"] == "True"
        for condition in obj.get("status", {}).get("conditions", [])
    )


def scheduled(obj):
    return any(
        condition["type"] == "PodScheduled" and condition["status"] == "True"
        for condition in obj.get("status", {}).get("conditions", [])
    )


def controller_status(kind, name):
    obj = get(kind, name)
    if obj and obj.get("status", {}).get("phase") == "Failed":
        status = obj["status"]
        raise RuntimeError(f"{kind}/{name} failed: {status.get('lastError') or status.get('conditions')}")
    return obj


def state(name):
    identity, counter = kubectl("exec", name, "--", "cat", "/tmp/dashboard-probe").split()
    return identity, int(counter)


def read_dashboard():
    request = urllib.request.Request(args.dashboard + "/api/state")
    if args.dashboard_password_file:
        password = Path(args.dashboard_password_file).read_bytes().rstrip(b"\r\n")
        request.add_header("Authorization", "Basic " + b64encode(b"dashboard:" + password).decode())
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def object_visible(kind, uid):
    return any(obj["uid"] == uid for obj in read_dashboard()["resources"].get(kind, []))


def hold_workspace(node):
    name = args.prefix + "-holder"
    create("Pod", name, {
        "nodeSelector": {"kubernetes.io/hostname": node},
        "automountServiceAccountToken": False, "restartPolicy": "Never",
        "volumes": [{"name": "workspace", "persistentVolumeClaim": {"claimName": claim_name, "readOnly": True}}],
        "containers": [{
            "name": "hold", "image": "mirror.ccs.tencentyun.com/library/busybox:1.36.1",
            "command": ["sleep", "900"],
            "volumeMounts": [{"name": "workspace", "mountPath": "/workspace", "readOnly": True}],
            "securityContext": {"runAsUser": 1000, "allowPrivilegeEscalation": False,
                                "capabilities": {"drop": ["ALL"]}},
        }],
    })
    until("Contender scheduled with the workspace claim", lambda: get("pod", name), scheduled)


def busy_workspace_evidence(snapshot_uid):
    until("Restore target exists", lambda: get("pod", target_name), bool, 80)

    def match(view):
        objects = view["resources"]
        target = next((item for item in objects.get("pods", []) if item["name"] == target_name), None)
        restore = next((item for item in objects.get("podrestores.agc.cloud.tencent.com", [])
                        if item["name"] == restore_name), None)
        if not target or not restore:
            return None
        if not any(item.get("uid") == snapshot_uid for item in restore.get("references", [])):
            return None
        if not any(item.get("uid") == target["uid"] for item in restore.get("references", [])) and not any(
            item.get("uid") == restore["uid"] for item in target.get("references", [])
        ):
            return None
        if not any(item["name"] == claim_name for item in target.get("references", [])):
            return None
        for event in view["events"]:
            if (event.get("object", {}).get("uid") == target["uid"] and event["type"] == "Warning"
                    and event["reason"] in {"FailedScheduling", "FailedAttachVolume", "FailedMount"}
                    and (claim_name in event["message"] or "volume" in event["message"].lower())):
                return {"namespace": args.namespace, "snapshotUID": snapshot_uid, "restoreUID": restore["uid"],
                        "targetUID": target["uid"], "workspace": claim_name, "eventReason": event["reason"],
                        "eventMessage": event["message"], "dashboardEvidence": True}
        return None

    return until("Dashboard traced the restore target, claim and Kubernetes warning",
                 lambda: match(read_dashboard()), bool, 100)


def submit_restore(snapshot_uid):
    create("PodRestore", restore_name, {
        "snapshotRef": {"name": snapshot_name, "uid": snapshot_uid},
        "targetPod": {"name": target_name, "placement": {"policy": "SameNode"}},
    })


def continue_contention():
    snapshot = controller_status("podsnapshot", snapshot_name)
    holder = get("pod", args.prefix + "-holder")
    if not snapshot or not snapshot.get("status", {}).get("restorable") or not holder or not scheduled(holder):
        raise RuntimeError("the previously started test snapshot or contender is unavailable")
    snapshot_uid = snapshot["metadata"]["uid"]
    if get("podrestore", restore_name) is None:
        submit_restore(snapshot_uid)
    return busy_workspace_evidence(snapshot_uid)


def verify():
    if args.workspace_class:
        create("PersistentVolumeClaim", claim_name, {
            "storageClassName": args.workspace_class, "accessModes": ["ReadWriteOncePod"],
            "resources": {"requests": {"storage": "1Gi"}},
        })
    spec = {
        "runtimeClassName": "cube",
        "automountServiceAccountToken": False,
        "restartPolicy": "Never",
        "containers": [{
            "name": "probe",
            "image": "mirror.ccs.tencentyun.com/library/busybox:1.36.1",
            "command": ["sh", "-ec"],
            "args": ["""id=$(cat /proc/sys/kernel/random/uuid)
n=0
while :; do
  n=$((n+1))
  printf '%s %s\n' "$id" "$n" > /tmp/dashboard-probe.next
  mv /tmp/dashboard-probe.next /tmp/dashboard-probe
  sleep 1
done"""],
            "readinessProbe": {"exec": {"command": ["test", "-s", "/tmp/dashboard-probe"]}},
            "securityContext": {"runAsNonRoot": True, "runAsUser": 1000,
                                "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "100m", "memory": "96Mi"},
                          "limits": {"cpu": "500m", "memory": "256Mi"}},
        }],
    }
    if args.node:
        spec["nodeSelector"] = {"kubernetes.io/hostname": args.node}
    if args.workspace_class:
        spec["securityContext"] = {"fsGroup": 1000}
        spec["volumes"] = [{"name": "workspace", "persistentVolumeClaim": {"claimName": claim_name}}]
        spec["containers"][0]["volumeMounts"] = [{"name": "workspace", "mountPath": "/workspace"}]
        spec["initContainers"] = [{
            "name": "prepare-test-directory", "image": "mirror.ccs.tencentyun.com/library/busybox:1.36.1",
            "command": ["sh", "-ec", "mkdir -p /workspace/dashboard-test; chown 1000:1000 /workspace/dashboard-test"],
            "volumeMounts": [{"name": "workspace", "mountPath": "/workspace"}],
            "resources": {"requests": {"cpu": "10m", "memory": "16Mi"},
                          "limits": {"cpu": "100m", "memory": "64Mi"}},
            "securityContext": {"runAsUser": 0, "allowPrivilegeEscalation": False,
                                "capabilities": {"drop": ["ALL"], "add": ["CHOWN"]}},
        }]
    create("Pod", source_name, spec)
    source = until("Source Pod Ready", lambda: get("pod", source_name), ready)
    old_uid = source["metadata"]["uid"]
    until("Source Pod visible in Dashboard", lambda: object_visible("pods", old_uid), bool, 35)
    original_state = state(source_name)
    workspace = None
    if args.workspace_class:
        workspace = get("pvc", claim_name)
        assert workspace["status"]["phase"] == "Bound"
        kubectl("exec", source_name, "--", "sh", "-ec", "cat /tmp/dashboard-probe > /workspace/dashboard-test/marker")
        marker = kubectl("exec", source_name, "--", "cat", "/workspace/dashboard-test/marker")
    create("PodSnapshot", snapshot_name, {
        "sourcePodRef": {"name": source_name, "uid": old_uid}, "snapshotType": "VM", "mode": "Pause",
    })
    snapshot = until(
        "Snapshot restorable", lambda: controller_status("podsnapshot", snapshot_name),
        lambda obj: obj.get("status", {}).get("restorable") is True,
    )
    snapshot_uid = snapshot["metadata"]["uid"]
    until("Original Pod removed", lambda: get("pod", source_name) is None, bool, 80)
    if args.contend_workspace:
        hold_workspace(source["spec"]["nodeName"])
    submit_restore(snapshot_uid)
    if args.contend_workspace:
        return busy_workspace_evidence(snapshot_uid)
    restored = until("Restored Pod Ready", lambda: get("pod", target_name), ready)
    restored_uid = restored["metadata"]["uid"]
    request = until(
        "Restore reports Pod UID", lambda: controller_status("podrestore", restore_name),
        lambda obj: obj.get("status", {}).get("targetUID") == restored_uid,
    )
    assert restored_uid != old_uid
    assert restored["spec"]["nodeName"] == source["spec"]["nodeName"]
    before = state(target_name)
    time.sleep(2)
    after = state(target_name)
    assert after[0] == before[0] == original_state[0] and after[1] > before[1] >= original_state[1]
    if workspace:
        restored_pvc = get("pvc", claim_name)
        assert restored_pvc["metadata"]["uid"] == workspace["metadata"]["uid"]
        assert kubectl("exec", target_name, "--", "cat", "/workspace/dashboard-test/marker") == marker

    def match_view(view):
        objects = view["resources"]
        source_record = next((item for item in objects.get("podsnapshots.agc.cloud.tencent.com", [])
                              if item["uid"] == snapshot_uid), None)
        restore_record = next((item for item in objects.get("podrestores.agc.cloud.tencent.com", [])
                               if item["uid"] == request["metadata"]["uid"]), None)
        target_record = next((item for item in objects.get("pods", []) if item["uid"] == restored_uid), None)
        return bool(source_record and restore_record and target_record
                    and any(ref.get("uid") == old_uid for ref in source_record["references"])
                    and {snapshot_uid, restored_uid} <= {ref.get("uid") for ref in restore_record["references"]}
                    and any(item.get("uid") == old_uid and item["action"] == "deleted" for item in view["changes"])
                    and (not workspace or any(ref["kind"] == "PersistentVolumeClaim" and ref["name"] == claim_name
                                              for ref in target_record.get("references", []))))

    until("Dashboard reports the source UID, restore UID links and observed source deletion", read_dashboard, match_view, 35)
    return {"namespace": args.namespace, "sourceUID": old_uid, "snapshotUID": snapshot_uid,
            "restoredUID": restored_uid, "counters": [original_state[1], before[1], after[1]],
            "placement": "SameNode", "runtimeClass": "cube", "dashboardEvidence": True,
            "workspaceUID": workspace["metadata"]["uid"] if workspace else None}


print(json.dumps(continue_contention() if args.continue_contention else verify(), indent=2))
