"""Print the Kubernetes manifests of the shop, built from the topology."""

import argparse
import json
from typing import Any

from shop.main import ADMIN_PORT_NAME, DATA_PORT_NAME
from shop.topology import GATEWAY, SERVICES, Service

NAMESPACE = "shop"
DATA_PORT = 8080
ADMIN_PORT = 9090

_SERVICE_ACCOUNT = "shop"
_LABELS = {"app.kubernetes.io/part-of": "shop"}
_DRAIN_S = 5

Manifest = dict[str, Any]


def _meta(name: str, labels: dict[str, str] | None = None) -> Manifest:
    return {"name": name, "namespace": NAMESPACE, "labels": _LABELS | (labels or {})}


def _container_security() -> Manifest:
    return {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }


def _pod_security() -> Manifest:
    return {
        "runAsNonRoot": True,
        "runAsUser": 10001,
        "seccompProfile": {"type": "RuntimeDefault"},
    }


def shared() -> list[Manifest]:
    """Namespace and the right to read EndpointSlices, which is how services find each other."""
    return [
        {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": NAMESPACE,
                "labels": _LABELS | {"pod-security.kubernetes.io/enforce": "restricted"},
            },
        },
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": _meta(_SERVICE_ACCOUNT)},
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": _meta("read-endpoints"),
            "rules": [
                {
                    "apiGroups": ["discovery.k8s.io"],
                    "resources": ["endpointslices"],
                    "verbs": ["list", "watch"],
                }
            ],
        },
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": _meta("read-endpoints"),
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": "read-endpoints",
            },
            "subjects": [
                {"kind": "ServiceAccount", "name": _SERVICE_ACCOUNT, "namespace": NAMESPACE}
            ],
        },
    ]


def _environment(service: Service, *, features: str, fault_injection: bool) -> list[Manifest]:
    values = {
        "SERVICE": service.name,
        "DATA_PORT": str(DATA_PORT),
        "ADMIN_PORT": str(ADMIN_PORT),
        "FEATURES": features,
        "FAULT_INJECTION": "on" if fault_injection else "off",
        "DRAIN_S": str(_DRAIN_S),
        "OTLP_ENDPOINT": "http://jaeger.observability:4318",
    }
    return [{"name": name, "value": value} for name, value in values.items()]


def deployment(service: Service, image: str, *, features: str, fault_injection: bool) -> Manifest:
    labels = {"app.kubernetes.io/name": service.name}
    container = {
        "name": "service",
        "image": image,
        "env": _environment(service, features=features, fault_injection=fault_injection),
        "ports": [
            {"name": DATA_PORT_NAME, "containerPort": DATA_PORT},
            {"name": ADMIN_PORT_NAME, "containerPort": ADMIN_PORT},
        ],
        # No CPU limit: throttling would show up as latency that no fault caused.
        "resources": {
            "requests": {"cpu": "50m", "memory": "80Mi"},
            "limits": {"memory": "256Mi"},
        },
        "readinessProbe": {
            "httpGet": {"path": "/healthz", "port": DATA_PORT_NAME},
            "periodSeconds": 5,
            "failureThreshold": 2,
        },
        # On the admin port, so an injected crash or hang does not restart the pod and end early.
        "livenessProbe": {
            "httpGet": {"path": "/livez", "port": ADMIN_PORT_NAME},
            "periodSeconds": 10,
            "timeoutSeconds": 5,
            "failureThreshold": 6,
        },
        "securityContext": _container_security(),
    }
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": _meta(service.name, labels),
        "spec": {
            "replicas": service.replicas,
            "selector": {"matchLabels": labels},
            "strategy": {"rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}},
            "template": {
                "metadata": {
                    "labels": _LABELS | labels,
                    "annotations": {
                        "prometheus.io/scrape": "true",
                        "prometheus.io/port": str(ADMIN_PORT),
                    },
                },
                "spec": {
                    "serviceAccountName": _SERVICE_ACCOUNT,
                    "securityContext": _pod_security(),
                    "terminationGracePeriodSeconds": _DRAIN_S + 15,
                    "containers": [container],
                },
            },
        },
    }


def service_object(service: Service) -> Manifest:
    """The Service. Callers use its EndpointSlices, so only the gateway needs a cluster IP."""
    labels = {"app.kubernetes.io/name": service.name}
    spec: Manifest = {
        "selector": labels,
        "ports": [
            {"name": DATA_PORT_NAME, "port": DATA_PORT, "targetPort": DATA_PORT_NAME},
            {"name": ADMIN_PORT_NAME, "port": ADMIN_PORT, "targetPort": ADMIN_PORT_NAME},
        ],
    }
    if service.name != GATEWAY:
        spec["clusterIP"] = "None"
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": _meta(service.name, labels),
        "spec": spec,
    }


def disruption_budget(service: Service) -> Manifest:
    labels = {"app.kubernetes.io/name": service.name}
    return {
        "apiVersion": "policy/v1",
        "kind": "PodDisruptionBudget",
        "metadata": _meta(service.name, labels),
        "spec": {"maxUnavailable": 1, "selector": {"matchLabels": labels}},
    }


def bench_pod(image: str) -> Manifest:
    """An idle pod to run experiments from, next to the services."""
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": _meta("bench"),
        "spec": {
            "serviceAccountName": _SERVICE_ACCOUNT,
            "securityContext": _pod_security(),
            "restartPolicy": "Never",
            "terminationGracePeriodSeconds": 0,
            "containers": [
                {
                    "name": "bench",
                    "image": image,
                    "command": ["sleep", "infinity"],
                    "resources": {"requests": {"cpu": "1", "memory": "256Mi"}},
                    "securityContext": _container_security(),
                    "volumeMounts": [{"name": "results", "mountPath": "/results"}],
                }
            ],
            "volumes": [{"name": "results", "emptyDir": {}}],
        },
    }


def build(image: str, *, features: str, fault_injection: bool) -> Manifest:
    items = shared()
    for service in SERVICES.values():
        items += [
            service_object(service),
            deployment(service, image, features=features, fault_injection=fault_injection),
            disruption_budget(service),
        ]
    if fault_injection:
        items.append(bench_pod(image))
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--features", default="resilient")
    parser.add_argument(
        "--experiments",
        action="store_true",
        help="allow fault injection and add the pod that runs experiments",
    )
    args = parser.parse_args()
    manifests = build(args.image, features=args.features, fault_injection=args.experiments)
    print(json.dumps(manifests, indent=2))


if __name__ == "__main__":
    main()
