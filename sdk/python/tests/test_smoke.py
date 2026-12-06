"""End-to-end smoke test against a running mindd.

Requires the server to be running locally at 127.0.0.1:7777 with the dev
config (configs/example.yaml). Driven by the SDK README quickstart.
"""
from __future__ import annotations

import datetime as dt
import os
import time
import uuid

import pytest

from mindd import MindD


TARGET = os.environ.get("MINDD_TARGET", "127.0.0.1:7777")
TOKEN = os.environ.get("MINDD_TOKEN")


pytestmark = pytest.mark.skipif(not TOKEN, reason="MINDD_TOKEN not set")


@pytest.fixture
def client():
    with MindD(TARGET, token=TOKEN) as m:
        yield m


def test_kv_roundtrip(client):
    key = f"smoke-{uuid.uuid4()}"
    client.kv.put("scratchpad", key, b"hello", content_type="text/plain")
    rec = client.kv.get("scratchpad", key)
    assert rec.found
    assert rec.value == b"hello"
    assert client.kv.delete("scratchpad", key).existed


def test_episodic_append_range(client):
    n = client.episodic.append("events", "smoke", b"x")
    assert n.cursor > 0
    events = list(client.episodic.range("events", after_cursor=n.cursor - 1, limit=1))
    assert events and events[0].cursor == n.cursor


def test_semantic_upsert_search(client):
    from mindd.semantic.v1 import semantic_pb2
    rid = f"smoke-{uuid.uuid4()}"
    client.semantic.upsert("notes", [
        semantic_pb2.Record(id=rid, content="banana split"),
    ])
    hits = client.semantic.search("notes", query_text="banana split", top_k=1)
    assert hits and hits[0].record.id == rid
    client.semantic.delete("notes", rid)


def test_semantic_documents(client):
    from mindd.semantic.v1 import semantic_pb2
    doc = f"doc-{uuid.uuid4()}"
    ids = [f"{doc}#r1#0", f"{doc}#r1#1"]
    meta = {"doc_id": doc, "doc_rev": "r1"}
    client.semantic.upsert("notes", [
        semantic_pb2.Record(id=ids[0], content="first", doc_id=doc, metadata=meta),
        semantic_pb2.Record(id=ids[1], content="second", doc_id=doc, chunk_index=1,
                            modality=semantic_pb2.MODALITY_IMAGE, metadata=meta),
    ])
    one = client.semantic.get("notes", ids[0])
    assert one.found and one.record.modality == semantic_pb2.MODALITY_TEXT
    many = client.semantic.multi_get("notes", [ids[1], "absent", ids[0]])
    assert [r.id for r in many] == [ids[1], ids[0]]
    assert [r.id for r in client.semantic.scan("notes", doc_id=doc)] == ids
    hits = client.semantic.search(
        "notes", query_text="second", doc_id=doc, modalities=[semantic_pb2.MODALITY_IMAGE],
    )
    assert [h.record.id for h in hits] == [ids[1]]
    assert client.semantic.expire(
        "notes", doc_id=doc, filter=meta,
        action=semantic_pb2.EXPIRE_ACTION_INVALIDATE, max_rows=10,
    ) == 2
    assert not client.semantic.get("notes", ids[0]).found


def test_lineage(client):
    from mindd.common.v1 import common_pb2
    from mindd.graph.v1 import graph_pb2
    from mindd.semantic.v1 import semantic_pb2
    run = uuid.uuid4().hex
    source = common_pb2.Ref(block="artifact", namespace="blobs", id=f"src-{run}")
    part = common_pb2.Ref(block="artifact", namespace="blobs", id=f"src-{run}", fragment="page=1")
    client.semantic.upsert("notes", [
        semantic_pb2.Record(id=f"{run}-c1", content="one", derived_from=[part]),
    ])
    client.graph.upsert_nodes("knowledge", [graph_pb2.Node(id=f"{run}-n", derived_from=[part])])
    chunks = client.semantic.list_derived("notes", source, include_records=True)
    assert list(chunks.ids) == [f"{run}-c1"] and not chunks.next_page_token
    assert chunks.records[0].derived_from[0].fragment == "page=1"
    nodes = client.graph.list_derived("knowledge", source)
    assert list(nodes.node_ids) == [f"{run}-n"] and not nodes.edge_ids
    # Episodic events and artifacts store the references and return them.
    ev = client.episodic.append("events", "summary", b"x", derived_from=[part])
    assert ev.derived_from[0].fragment == "page=1"
    client.artifact.put("blobs", b"x", id=f"derived-{run}", derived_from=[part])
    assert client.artifact.stat("blobs", f"derived-{run}").meta.derived_from[0].id == f"src-{run}"
    assert client.artifact.delete("blobs", f"derived-{run}")


def test_artifact_roundtrip(client):
    rid = f"smoke-{uuid.uuid4()}"
    payload = os.urandom(2048)
    ref = client.artifact.put("blobs", payload, id=rid, content_type="application/octet-stream")
    assert ref.size == len(payload)
    got = client.artifact.get("blobs", rid)
    assert got == payload
    assert client.artifact.delete("blobs", rid)


def test_lease_acquire_release(client):
    key = f"smoke-{uuid.uuid4()}"
    handle = client.lease.acquire("locks", key, ttl=dt.timedelta(seconds=30))
    assert handle.holder_id
    info = client.lease.inspect("locks", key)
    assert info.held and info.handle.holder_id == handle.holder_id
    assert client.lease.release(handle.holder_id, "locks", key)
