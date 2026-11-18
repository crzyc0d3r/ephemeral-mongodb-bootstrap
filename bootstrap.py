"""Create, await and exercise a temporary development database; offline by default."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

API = "https://cloud.mongodb.com/api/atlas/v2/unauth/ephemeralClusters"
ACCEPT = "application/vnd.atlas.preview+json"


class BootstrapError(RuntimeError):
    """A provisioning or development-data operation failed."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        raise HTTPError(request.full_url, code, "redirect rejected", headers, response)


class AtlasTransport:
    """Small transport for the documented preview API; never logs response bodies."""

    def __init__(self, timeout=15):
        self.timeout = timeout
        self.opener = build_opener(NoRedirect())

    def request(self, method, url, payload=None):
        body = json.dumps(payload).encode() if payload is not None else None
        request = Request(url, data=body, method=method, headers={
            "Accept": ACCEPT, "Content-Type": "application/json"})
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                raw = response.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise BootstrapError("Atlas response exceeds 1 MiB")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise BootstrapError("Atlas response must be an object")
            return value
        except HTTPError as exc:
            raise BootstrapError(f"Atlas request failed (HTTP {exc.code})") from None
        except (URLError, OSError, TimeoutError):
            raise BootstrapError("Atlas request failed: network error or timeout") from None
        except (ValueError, UnicodeError):
            raise BootstrapError("Atlas response is invalid JSON") from None


def cluster_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
        raise BootstrapError("invalid cluster id")
    return value


@dataclass(frozen=True, repr=False)
class CreatedCluster:
    id: str
    connection_string: str
    claim_url: str
    expires_at: str
    status: str

    def __repr__(self):
        return f"CreatedCluster(id={self.id!r}, credentials=<redacted>)"

    @classmethod
    def parse(cls, value):
        try:
            cid = cluster_id(value["clusterId"])
            uri = value["connectionString"]
            claim = value["claimUrl"]
            expiry = value["expiresAt"]
            status = value["status"]
            parsed = urlsplit(uri)
            claim_parts = urlsplit(claim)
            timestamp = datetime.fromisoformat(expiry.replace("Z", "+00:00"))
            if (parsed.scheme != "mongodb+srv" or not parsed.hostname or not parsed.username
                    or not parsed.password or claim_parts.scheme != "https"
                    or claim_parts.hostname != "account.mongodb.com" or timestamp.tzinfo is None
                    or status not in {"PROVISIONING", "ACTIVE", "PAUSED"}):
                raise ValueError()
            return cls(cid, uri, claim, expiry, status)
        except (KeyError, TypeError, ValueError, AttributeError):
            raise BootstrapError("Atlas create response has invalid or missing fields") from None

    def public(self):
        return {"cluster_id": self.id, "status": self.status, "expires_at": self.expires_at,
                "connection_string": "<redacted>", "claim_url": "<redacted>"}


class AtlasClient:
    def __init__(self, transport):
        self.transport = transport
        self.created = {}

    def create(self, name):
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]{0,63}", name):
            raise ValueError("cluster name must start with a letter and contain 1-64 letters, digits or hyphens")
        created = CreatedCluster.parse(self.transport.request("POST", API + ":create", {"clusterName": name}))
        self.created[created.id] = created
        return created

    def status(self, cid):
        cid = cluster_id(cid)
        value = self.transport.request("GET", API + "/" + quote(cid, safe=""))
        if not isinstance(value, dict) or value.get("clusterId", cid) != cid or value.get("status") not in {"PROVISIONING", "ACTIVE", "PAUSED"}:
            raise BootstrapError("Atlas status response does not match the cluster")
        return value["status"]

    def wait(self, created, *, timeout=120.0, interval=2.0, clock=time.monotonic, sleep=time.sleep):
        validate_poll(timeout, interval)
        if self.created.get(created.id) != created:
            raise BootstrapError("this client did not create the requested cluster")
        deadline = clock() + timeout
        state = created.status
        while state != "ACTIVE":
            if state == "PAUSED":
                raise BootstrapError("cluster is paused; a human must claim it before use")
            remaining = deadline - clock()
            if remaining <= 0:
                raise BootstrapError("cluster did not become active before timeout")
            sleep(min(interval, remaining))
            if clock() >= deadline:
                raise BootstrapError("cluster did not become active before timeout")
            state = self.status(created.id)
        return "ACTIVE"


def validate_poll(timeout, interval):
    if (isinstance(timeout, bool) or isinstance(interval, bool)
            or not isinstance(timeout, (int, float)) or not isinstance(interval, (int, float))
            or not 0 < timeout <= 3600 or not 0 < interval <= timeout):
        raise ValueError("require 0 < poll interval <= timeout <= 3600 seconds")


def save_private_state(created, path):
    """Exclusive creation prevents replacing another cluster's only credentials."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        json.dump({"clusterId": created.id, "connectionString": created.connection_string,
                   "claimUrl": created.claim_url, "expiresAt": created.expires_at,
                   "status": created.status}, handle, indent=2)


def exercise_created_database(client, created, *, mongo_factory=None):
    if client.created.get(created.id) != created:
        raise BootstrapError("refusing data writes to a cluster not created by this client")
    if mongo_factory is None:
        try:
            from pymongo import MongoClient
        except ImportError:
            raise BootstrapError("install pymongo to use --insert-demo") from None
        mongo_factory = MongoClient
    database_name = "bootstrap_demo_" + uuid4().hex
    try:
        with mongo_factory(created.connection_string, serverSelectionTimeoutMS=5000,
                           connectTimeoutMS=5000) as mongo:
            collection = mongo[database_name]["records"]
            collection.insert_one({"_id": "owned-example", "message": "temporary development data"})
            found = collection.find_one({"_id": "owned-example"})
            if not isinstance(found, dict) or found.get("message") != "temporary development data":
                raise BootstrapError("development record could not be read back")
        return {"database": database_name, "inserted": 1, "read_back": True}
    except BootstrapError:
        raise
    except Exception:
        # Driver errors may contain credentials or connection strings.
        raise BootstrapError("MongoDB development data operation failed") from None


class DemoTransport:
    def __init__(self):
        self.calls = []

    def request(self, method, url, payload=None):
        self.calls.append({"method": method, "path": url.removeprefix(API), "payload": payload})
        if method == "POST":
            return {"clusterId": "demo-cluster", "connectionString": "mongodb+srv://demo:placeholder@demo.invalid/",
                    "claimUrl": "https://account.mongodb.com/account/register?claimId=demo-placeholder",
                    "expiresAt": "2099-01-01T00:00:00Z", "status": "PROVISIONING"}
        return {"clusterId": "demo-cluster", "status": "ACTIVE"}


class DemoMongo:
    def __init__(self, *args, **kwargs):
        self.records = {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def __getitem__(self, name):
        return self

    def insert_one(self, value):
        self.records[value["_id"]] = value.copy()

    def find_one(self, query):
        return self.records.get(query["_id"])


def demo():
    transport = DemoTransport()
    client = AtlasClient(transport)
    created = client.create("DemoCluster")
    status = client.wait(created, interval=.001)
    return {"mode": "offline simulation; no cloud resources or database connections", "quality_evidence": False,
            "cluster": {**created.public(), "status": status}, "calls": transport.calls,
            "data": exercise_created_database(client, created, mongo_factory=DemoMongo)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Create a real ephemeral Atlas cluster")
    parser.add_argument("--cluster-name", default="DevelopmentCluster")
    parser.add_argument("--state", type=Path, default=Path(".local/cluster.secret.json"))
    parser.add_argument("--timeout-seconds", type=float, default=120)
    parser.add_argument("--poll-interval", type=float, default=2)
    parser.add_argument("--insert-demo", action="store_true")
    args = parser.parse_args(argv)
    try:
        if not args.live:
            result = demo()
        else:
            validate_poll(args.timeout_seconds, args.poll_interval)
            if args.state.exists():
                raise BootstrapError("state file already exists; choose another path before creating a cluster")
            client = AtlasClient(AtlasTransport())
            created = client.create(args.cluster_name)
            save_private_state(created, args.state)
            status = client.wait(created, timeout=args.timeout_seconds, interval=args.poll_interval)
            result = {"mode": "live", "cluster": {**created.public(), "status": status},
                      "state_saved": str(args.state), "data": None}
            if args.insert_demo:
                result["data"] = exercise_created_database(client, created)
        print(json.dumps(result, indent=2, allow_nan=False))
        return 0
    except (BootstrapError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
