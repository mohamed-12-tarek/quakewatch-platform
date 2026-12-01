#!/usr/bin/env python3
"""Deploy the QuakeWatch_Ingestion NiFi flow and export it to config/nifi/flow.json.

The script is intentionally idempotent: when the process group already exists it is
stopped and removed, then rebuilt from this definition. That keeps the running canvas
and the committed flow export in sync.

Environment (read from the shell or the project .env):
  NIFI_URL                 default https://localhost:8443
  NIFI_SINGLE_USER_USERNAME
  NIFI_SINGLE_USER_PASSWORD
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_FLOW_PATH = PROJECT_ROOT / "config" / "nifi" / "flow.json"
PROCESS_GROUP_NAME = "QuakeWatch_Ingestion"

EVENT_SCHEMA = {
    "type": "record",
    "name": "QuakeWatchEvent",
    "namespace": "org.quakewatch",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "magnitude", "type": ["null", "double"], "default": None},
        {"name": "place", "type": ["null", "string"], "default": None},
        {"name": "longitude", "type": "double"},
        {"name": "latitude", "type": "double"},
        {"name": "depth_km", "type": ["null", "double"], "default": None},
        {"name": "event_time", "type": "string"},
        {"name": "event_type", "type": ["null", "string"], "default": None},
        {"name": "status", "type": ["null", "string"], "default": None},
        {"name": "source", "type": "string"},
        {"name": "ingest_time", "type": "string"},
    ],
}


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


class NifiError(RuntimeError):
    pass


class NifiClient:
    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.session = requests.Session()
        self.session.verify = False
        self.token: str | None = None

    # -- low level ---------------------------------------------------------
    def _headers(self) -> dict[str, str]:
        if not self.token:
            return {}
        return {"Authorization": f"Bearer {self.token}"}

    def request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        url = f"{self.base_url}/nifi-api{path}"
        response = self.session.request(
            method, url, headers=self._headers(), timeout=60, **kwargs
        )
        if response.status_code == 401 and path != "/access/token":
            self.login()
            response = self.session.request(
                method, url, headers=self._headers(), timeout=60, **kwargs
            )
        return response

    def json(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.request(method, path, **kwargs)
        if response.status_code >= 400:
            raise NifiError(
                f"{method} {path} -> {response.status_code}: {response.text[:1500]}"
            )
        if not response.content:
            return None
        return response.json()

    # -- auth --------------------------------------------------------------
    def login(self) -> None:
        response = self.session.post(
            f"{self.base_url}/nifi-api/access/token",
            data={"username": self.username, "password": self.password},
            timeout=60,
        )
        if response.status_code not in (200, 201):
            raise NifiError(
                f"NiFi login failed ({response.status_code}): {response.text[:500]}"
            )
        self.token = response.text.strip()

    def wait_until_ready(self, timeout_seconds: int = 300) -> None:
        deadline = time.time() + timeout_seconds
        last_error = "unknown"
        while time.time() < deadline:
            try:
                self.login()
                root = self.json("GET", "/flow/process-groups/root")
                if root and root.get("processGroupFlow"):
                    return
                last_error = "root process group not available"
            except Exception as exc:  # noqa: BLE001 - readiness probe
                last_error = str(exc)
            time.sleep(5)
        raise NifiError(f"NiFi did not become ready: {last_error}")

    # -- descriptors -------------------------------------------------------
    def processor_types(self) -> dict[str, dict[str, Any]]:
        data = self.json("GET", "/flow/processor-types")
        return {item["type"]: item for item in data.get("processorTypes", [])}

    def service_types(self) -> dict[str, dict[str, Any]]:
        data = self.json("GET", "/flow/controller-service-types")
        return {item["type"]: item for item in data.get("controllerServiceTypes", [])}

    # -- process group -----------------------------------------------------
    def root_group_id(self) -> str:
        data = self.json("GET", "/flow/process-groups/root")
        return data["processGroupFlow"]["id"]

    def find_child_group(self, parent_id: str, name: str) -> dict[str, Any] | None:
        data = self.json("GET", f"/process-groups/{parent_id}/process-groups")
        for item in data.get("processGroups", []):
            if item["component"]["name"] == name:
                return item
        return None

    def delete_group(self, group: dict[str, Any]) -> None:
        group_id = group["id"]
        revision = group["revision"]
        try:
            self.request(
                "PUT",
                f"/process-groups/{group_id}/run-status",
                json={"revision": revision, "state": "STOPPED"},
            )
        except Exception:  # noqa: BLE001 - best effort stop
            pass
        # Individual processors must be stopped before the group can be removed.
        processors = self.json("GET", f"/process-groups/{group_id}/processors")
        for item in processors.get("processors", []):
            if item["component"].get("state") == "STOPPED":
                continue
            try:
                self.json(
                    "PUT",
                    f"/processors/{item['id']}/run-status",
                    json={
                        "revision": item["revision"],
                        "state": "STOPPED",
                        "disconnectedNodeAcknowledged": False,
                    },
                )
            except Exception:  # noqa: BLE001 - best effort stop
                pass
        deadline = time.time() + 60
        while time.time() < deadline:
            processors = self.json("GET", f"/process-groups/{group_id}/processors")
            states = [
                (item["component"].get("state"), item["component"].get("physicalState"))
                for item in processors.get("processors", [])
            ]
            if all(
                state == "STOPPED" and physical in {"STOPPED", "NOT_RUNNING"}
                for state, physical in states
            ):
                break
            time.sleep(2)
        # A processor that is invalid can remain in STARTING and block deletion;
        # explicitly terminate its worker threads.
        processors = self.json("GET", f"/process-groups/{group_id}/processors")
        for item in processors.get("processors", []):
            physical = item["component"].get("physicalState")
            if physical in {"STOPPED", "NOT_RUNNING"}:
                continue
            try:
                self.json("DELETE", f"/processors/{item['id']}/threads")
            except Exception:  # noqa: BLE001 - best effort terminate
                pass
            # Re-assert STOPPED so the processor leaves the STARTING state.
            try:
                current = self.json("GET", f"/processors/{item['id']}")
                self.json(
                    "PUT",
                    f"/processors/{item['id']}/run-status",
                    json={
                        "revision": current["revision"],
                        "state": "STOPPED",
                        "disconnectedNodeAcknowledged": False,
                    },
                )
            except Exception:  # noqa: BLE001 - best effort stop
                pass
        # Controller services must be disabled before their group can be removed.
        services = self.json(
            "GET", f"/flow/process-groups/{group_id}/controller-services"
        )
        for item in services.get("controllerServices", []):
            service = item["component"]
            if service.get("state") == "DISABLED":
                continue
            try:
                self.json(
                    "PUT",
                    f"/controller-services/{item['id']}/run-status",
                    json={
                        "revision": item["revision"],
                        "state": "DISABLED",
                        "disconnectedNodeAcknowledged": False,
                    },
                )
            except Exception:  # noqa: BLE001 - best effort disable
                pass
        deadline = time.time() + 60
        while time.time() < deadline:
            services = self.json(
                "GET", f"/flow/process-groups/{group_id}/controller-services"
            )
            states = [
                item["component"].get("state")
                for item in services.get("controllerServices", [])
            ]
            if all(state == "DISABLED" for state in states):
                break
            time.sleep(2)
        # The revision may have advanced after the run-status changes.
        current = self.json("GET", f"/process-groups/{group_id}")
        response = self.request(
            "DELETE",
            f"/process-groups/{group_id}",
            params={
                "version": current["revision"]["version"],
                "disconnected": "true",
            },
        )
        if response.status_code >= 400:
            raise NifiError(
                f"Could not delete process group {group_id}: "
                f"{response.status_code} {response.text[:1000]}"
            )

    def create_group(self, parent_id: str, name: str) -> dict[str, Any]:
        payload = {
            "revision": {"version": 0},
            "component": {"name": name, "position": {"x": 0, "y": 0}},
        }
        return self.json("POST", f"/process-groups/{parent_id}/process-groups", json=payload)


def resolve_properties(
    component: dict[str, Any],
    requested: dict[str, Any],
    *,
    allow_dynamic: bool,
) -> dict[str, Any]:
    """Translate display-name keys into canonical descriptor names.

    Dynamic properties (for example UpdateAttribute's attribute names) are not
    present in the descriptor list and are passed through unchanged when the
    component supports them.
    """
    descriptors = component.get("descriptors") or component.get("propertyDescriptors") or {}
    if isinstance(descriptors, dict):
        items = []
        for key, descriptor in descriptors.items():
            if isinstance(descriptor, dict):
                descriptor = dict(descriptor)
                descriptor.setdefault("name", key)
                items.append(descriptor)
    else:
        items = [item for item in descriptors if isinstance(item, dict)]
    by_name = {item.get("name"): item.get("name") for item in items}
    by_display = {
        (item.get("displayName") or "").lower(): item.get("name")
        for item in items
    }
    resolved: dict[str, Any] = {}
    for key, value in requested.items():
        canonical = by_name.get(key)
        if canonical is None:
            canonical = by_display.get(key.lower())
        if canonical is None:
            if not allow_dynamic:
                raise NifiError(
                    f"Property {key!r} not found on {component.get('type')}"
                )
            canonical = key
        resolved[canonical] = value
    return resolved


class FlowBuilder:
    def __init__(self, client: NifiClient, group_id: str) -> None:
        self.client = client
        self.group_id = group_id
        self.processors = client.processor_types()
        self.services = client.service_types()
        self.created_processors: dict[str, dict[str, Any]] = {}
        self.created_services: dict[str, dict[str, Any]] = {}
        self.created_funnels: dict[str, dict[str, Any]] = {}

    # -- controller services ----------------------------------------------
    def ensure_service(
        self, key: str, service_type: str, name: str, properties: dict[str, Any]
    ) -> dict[str, Any]:
        if service_type not in self.services:
            raise NifiError(f"Controller service type not available: {service_type}")
        payload = {
            "revision": {"version": 0},
            "component": {"name": name, "type": service_type},
        }
        entity = self.client.json(
            "POST", f"/process-groups/{self.group_id}/controller-services", json=payload
        )
        # The type catalogue omits property descriptors, so read them from the
        # created instance and then apply the requested configuration.
        full = self.client.json("GET", f"/controller-services/{entity['id']}")
        component = full["component"]
        component["properties"] = resolve_properties(
            component, properties, allow_dynamic=False
        )
        updated = self.client.json(
            "PUT",
            f"/controller-services/{entity['id']}",
            json={"revision": full["revision"], "component": component},
        )
        self.created_services[key] = updated
        return updated

    def enable_services(self) -> None:
        for key, entity in self.created_services.items():
            service_id = entity["id"]
            revision = entity["revision"]
            self.client.json(
                "PUT",
                f"/controller-services/{service_id}/run-status",
                json={
                    "revision": revision,
                    "state": "ENABLED",
                    "disconnectedNodeAcknowledged": False,
                },
            )
            # Wait for the service to reach ENABLED before processors reference it.
            deadline = time.time() + 60
            while time.time() < deadline:
                current = self.client.json("GET", f"/controller-services/{service_id}")
                state = current["component"]["state"]
                if state == "ENABLED":
                    break
                if state in {"DISABLED", "INVALID"}:
                    raise NifiError(
                        f"Controller service {key} failed to enable: "
                        f"{current['component'].get('validationErrors')}"
                    )
                time.sleep(2)
            else:
                raise NifiError(f"Controller service {key} did not enable in time")

    # -- processors --------------------------------------------------------
    def add_processor(
        self,
        key: str,
        processor_type: str,
        name: str,
        properties: dict[str, Any],
        position: tuple[int, int],
        auto_terminate: list[str] | None = None,
        scheduling_period: str | None = None,
    ) -> dict[str, Any]:
        info = self.processors.get(processor_type)
        if info is None:
            raise NifiError(f"Processor type not available: {processor_type}")
        bundle = info["bundle"]
        definition = self.client.json(
            "GET",
            f"/flow/processor-definition/{bundle['group']}/{bundle['artifact']}"
            f"/{bundle['version']}/{processor_type}",
        )
        resolved = resolve_properties(
            {"type": processor_type, "descriptors": definition.get("propertyDescriptors")},
            properties,
            allow_dynamic=True,
        )
        payload = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "type": processor_type,
                "position": {"x": position[0], "y": position[1]},
            },
        }
        entity = self.client.json(
            "POST", f"/process-groups/{self.group_id}/processors", json=payload
        )
        # Processor configuration lives under component.config; merge request
        # properties into the defaults returned by the instance.
        full = self.client.json("GET", f"/processors/{entity['id']}")
        full_component = full["component"]
        config = full_component["config"]
        config.setdefault("properties", {}).update(resolved)
        if auto_terminate:
            terminated = set(config.get("autoTerminatedRelationships") or [])
            terminated.update(auto_terminate)
            config["autoTerminatedRelationships"] = sorted(terminated)
        if scheduling_period:
            config["schedulingPeriod"] = scheduling_period
        updated = self.client.json(
            "PUT",
            f"/processors/{entity['id']}",
            json={"revision": full["revision"], "component": full_component},
        )
        self.created_processors[key] = updated
        return updated

    def add_funnel(self, key: str, name: str, position: tuple[int, int]) -> dict[str, Any]:
        payload = {
            "revision": {"version": 0},
            "component": {"name": name, "position": {"x": position[0], "y": position[1]}},
        }
        entity = self.client.json(
            "POST", f"/process-groups/{self.group_id}/funnels", json=payload
        )
        self.created_funnels[key] = entity
        return entity

    def connect(
        self,
        source_key: str,
        relationships: list[str],
        destination_key: str,
    ) -> None:
        source = self.created_processors[source_key]
        if destination_key in self.created_funnels:
            destination = self.created_funnels[destination_key]
            destination_type = "FUNNEL"
        else:
            destination = self.created_processors[destination_key]
            destination_type = "PROCESSOR"
        payload = {
            "revision": {"version": 0},
            "component": {
                "source": {
                    "id": source["id"],
                    "type": "PROCESSOR",
                    "groupId": self.group_id,
                },
                "destination": {
                    "id": destination["id"],
                    "type": destination_type,
                    "groupId": self.group_id,
                },
                "selectedRelationships": relationships,
            },
        }
        self.client.json(
            "POST", f"/process-groups/{self.group_id}/connections", json=payload
        )

    def start_processors(self) -> None:
        for entity in self.created_processors.values():
            processor_id = entity["id"]
            current = self.client.json("GET", f"/processors/{processor_id}")
            self.client.json(
                "PUT",
                f"/processors/{processor_id}/run-status",
                json={
                    "revision": current["revision"],
                    "state": "RUNNING",
                    "disconnectedNodeAcknowledged": False,
                },
            )


def build_flow(client: NifiClient, group_id: str) -> FlowBuilder:
    builder = FlowBuilder(client, group_id)

    reader_type = "org.apache.nifi.json.JsonTreeReader"
    writer_type = "org.apache.nifi.json.JsonRecordSetWriter"
    kafka_service_type = "org.apache.nifi.kafka.service.Kafka3ConnectionService"

    reader = builder.ensure_service(
        "json_reader",
        reader_type,
        "QuakeWatch_JsonTreeReader",
        {
            "Schema Access Strategy": "schema-text-property",
            "Schema Text": json.dumps(EVENT_SCHEMA),
        },
    )
    writer = builder.ensure_service(
        "json_writer",
        writer_type,
        "QuakeWatch_JsonRecordSetWriter",
        {
            "Schema Write Strategy": "no-schema",
            "Pretty Print JSON": "false",
        },
    )
    kafka = builder.ensure_service(
        "kafka_connection",
        kafka_service_type,
        "QuakeWatch_Kafka3ConnectionService",
        {
            "Bootstrap Servers": "kafka:9092",
            "Security Protocol": "PLAINTEXT",
        },
    )
    builder.enable_services()

    listen_info = builder.processors["org.apache.nifi.processors.standard.ListenHTTP"]
    validate_info = builder.processors["org.apache.nifi.processors.standard.ValidateRecord"]
    publish_info = builder.processors["org.apache.nifi.kafka.processors.PublishKafka"]
    retry_info = builder.processors["org.apache.nifi.processors.standard.RetryFlowFile"]

    def publish_props(topic: str) -> dict[str, Any]:
        return {
            "Kafka Connection Service": kafka["id"],
            "Topic Name": topic,
            "Delivery Guarantee": "all",
            "Kafka Key": "${event_id}",
        }

    builder.add_funnel(
        "unrecoverable", "Unrecoverable_DLQ_Failures", (1800, 320)
    )

    builder.add_processor(
        "content_listener",
        "org.apache.nifi.processors.standard.ListenHTTP",
        "ListenHTTP_Content",
        {
            "Base Path": "contentListener",
            "Listening Port": "8082",
            "Max Unconfirmed Flowfile Time": "60 sec",
        },
        (0, 0),
    )
    builder.add_processor(
        "dlq_listener",
        "org.apache.nifi.processors.standard.ListenHTTP",
        "ListenHTTP_DLQ",
        {
            "Base Path": "dlqListener",
            "Listening Port": "8083",
            "Max Unconfirmed Flowfile Time": "60 sec",
        },
        (0, 320),
    )
    builder.add_processor(
        "validate",
        "org.apache.nifi.processors.standard.ValidateRecord",
        "ValidateRecord_CanonicalEvent",
        {
            "Record Reader": reader["id"],
            "Record Writer": writer["id"],
            "Schema Access Strategy": "schema-text-property",
            "Schema Text": json.dumps(EVENT_SCHEMA),
            "Allow Extra Fields": "true",
            "Strict Type Checking": "false",
            "Validation Details Attribute Name": "validation.details",
        },
        (360, 0),
    )
    builder.add_processor(
        "invalid_enrich",
        "org.apache.nifi.processors.attributes.UpdateAttribute",
        "EnrichInvalidRecord",
        {
            "error.stage": "nifi_validation",
            "error.reason": "${validation.details}",
            "dlq_time": "${now():format('yyyy-MM-dd HH:mm:ss.SSS')}",
        },
        (720, 160),
    )
    builder.add_processor(
        "raw_failed_enrich",
        "org.apache.nifi.processors.attributes.UpdateAttribute",
        "EnrichKafkaPublishFailure",
        {
            "error.stage": "nifi_kafka_publish",
            "error.reason": "Kafka publish retries exhausted",
            "dlq_time": "${now():format('yyyy-MM-dd HH:mm:ss.SSS')}",
        },
        (720, 400),
    )
    builder.add_processor(
        "publish_raw",
        "org.apache.nifi.kafka.processors.PublishKafka",
        "PublishKafka_Raw",
        publish_props("quake.raw"),
        (1080, 0),
        auto_terminate=["success"],
    )
    builder.add_processor(
        "publish_dlq_valid",
        "org.apache.nifi.kafka.processors.PublishKafka",
        "PublishKafka_DLQ_Invalid",
        publish_props("quake.dlq"),
        (1080, 160),
        auto_terminate=["success"],
    )
    builder.add_processor(
        "publish_dlq_listener",
        "org.apache.nifi.kafka.processors.PublishKafka",
        "PublishKafka_DLQ_Bridge",
        publish_props("quake.dlq"),
        (360, 320),
        auto_terminate=["success"],
    )
    retry_props = {"Maximum Retries": "3", "Penalize Retries": "true"}
    builder.add_processor(
        "retry_raw",
        "org.apache.nifi.processors.standard.RetryFlowFile",
        "RetryKafkaRaw",
        dict(retry_props),
        (1440, 0),
    )
    builder.add_processor(
        "retry_dlq_valid",
        "org.apache.nifi.processors.standard.RetryFlowFile",
        "RetryKafkaDlqInvalid",
        dict(retry_props),
        (1440, 160),
    )
    builder.add_processor(
        "retry_dlq_listener",
        "org.apache.nifi.processors.standard.RetryFlowFile",
        "RetryKafkaDlqBridge",
        dict(retry_props),
        (720, 320),
    )

    builder.connect("content_listener", ["success"], "validate")
    builder.connect("validate", ["valid"], "publish_raw")
    builder.connect("validate", ["invalid", "failure"], "invalid_enrich")
    builder.connect("invalid_enrich", ["success"], "publish_dlq_valid")
    builder.connect("dlq_listener", ["success"], "publish_dlq_listener")
    builder.connect("publish_raw", ["failure"], "retry_raw")
    builder.connect("retry_raw", ["retry"], "publish_raw")
    builder.connect("retry_raw", ["retries_exceeded"], "raw_failed_enrich")
    builder.connect("raw_failed_enrich", ["success"], "publish_dlq_valid")
    builder.connect("publish_dlq_valid", ["failure"], "retry_dlq_valid")
    builder.connect("retry_dlq_valid", ["retry"], "publish_dlq_valid")
    builder.connect("retry_dlq_valid", ["retries_exceeded"], "unrecoverable")
    builder.connect("publish_dlq_listener", ["failure"], "retry_dlq_listener")
    builder.connect("retry_dlq_listener", ["retry"], "publish_dlq_listener")
    builder.connect("retry_dlq_listener", ["retries_exceeded"], "unrecoverable")

    return builder


def export_flow(client: NifiClient, group_id: str, destination: Path) -> None:
    response = client.request("GET", f"/process-groups/{group_id}/download")
    if response.status_code >= 400:
        raise NifiError(
            f"Flow export failed ({response.status_code}): {response.text[:1000]}"
        )
    payload = response.json()
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8"
    )
    print(f"Exported flow definition to {destination}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--flow-path", type=Path, default=DEFAULT_FLOW_PATH)
    parser.add_argument("--keep-existing", action="store_true")
    parser.add_argument(
        "--if-missing",
        action="store_true",
        help="exit 0 without touching NiFi when the process group already exists "
        "(used by the nifi-flow-deploy Compose job so restarts keep queued FlowFiles)",
    )
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")

    base_url = os.getenv("NIFI_URL", "https://localhost:8443")
    username = os.getenv("NIFI_SINGLE_USER_USERNAME") or os.getenv(
        "NIFI_SINGLE_USER_CREDENTIALS_USERNAME"
    )
    password = os.getenv("NIFI_SINGLE_USER_PASSWORD") or os.getenv(
        "NIFI_SINGLE_USER_CREDENTIALS_PASSWORD"
    )
    if not username or not password:
        print(
            "NIFI_SINGLE_USER_USERNAME and NIFI_SINGLE_USER_PASSWORD must be set",
            file=sys.stderr,
        )
        return 2

    client = NifiClient(base_url, username, password)
    client.wait_until_ready()

    root_id = client.root_group_id()
    existing = client.find_child_group(root_id, PROCESS_GROUP_NAME)
    if existing and args.if_missing:
        print(f"Process group {PROCESS_GROUP_NAME} already exists ({existing['id']}); nothing to do")
        return 0
    if existing and not args.keep_existing:
        print(f"Removing existing process group {PROCESS_GROUP_NAME} ({existing['id']})")
        client.delete_group(existing)
        existing = None

    if existing:
        group_id = existing["id"]
        print(f"Reusing existing process group {group_id}")
    else:
        group = client.create_group(root_id, PROCESS_GROUP_NAME)
        group_id = group["id"]
        print(f"Created process group {PROCESS_GROUP_NAME} ({group_id})")

    builder = build_flow(client, group_id)
    builder.start_processors()
    print("All processors started")

    export_flow(client, group_id, args.flow_path)
    print(f"NiFi UI: {base_url}/nifi")
    print("Content listener: http://localhost:8082/contentListener")
    print("DLQ listener: http://localhost:8083/dlqListener")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
