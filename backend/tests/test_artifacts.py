from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
from threading import Barrier
from urllib.parse import unquote

import pytest

import app.artifacts as artifacts_module
from app.artifacts import ArtifactStore, ArtifactRef
from app.contracts import canonical_json


def _identity(**overrides: object) -> dict[str, object]:
    identity: dict[str, object] = {
        "tenant_id": "tenant-a",
        "run_id": "run-a",
        "node_id": "node-a",
        "ordinal": 1,
        "kind": "output",
    }
    identity.update(overrides)
    return identity


def _path(root: Path, reference: ArtifactRef) -> Path:
    relative = Path(unquote(reference.ref.removeprefix("artifact:///")))
    return root / relative


def _files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file()]


def test_artifact_round_trip_uses_canonical_bytes_hash_and_size(tmp_path: Path) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    value = {"text": "café β", "nested": {"b": [2, 1], "a": True}}
    expected_bytes = canonical_json(value).encode("utf-8")

    # Act
    reference = store.write(value, **_identity(kind="output_v2"))

    # Assert
    path = _path(root, reference)
    assert reference.hash == hashlib.sha256(expected_bytes).hexdigest()
    assert reference.size == len(expected_bytes)
    assert path.read_bytes() == expected_bytes
    assert store.read(reference.ref) == value
    assert _files(root) == [path]


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-001: percent-encoded write paths and decoded read paths disagree "
        "for accepted unicode and spaced identity components"
    ),
)
def test_artifact_round_trip_supports_unicode_and_spaces_in_identities(
    tmp_path: Path,
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")
    identity = _identity(
        tenant_id="tenant-β",
        run_id="run 1",
        node_id="node-✓",
    )

    # Act
    reference = store.write({"value": "durable"}, **identity)

    # Assert
    assert store.read(reference.ref) == {"value": "durable"}


def test_same_artifact_identity_is_isolated_by_tenant(tmp_path: Path) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    value = {"value": "shared"}

    # Act
    tenant_a = store.write(value, **_identity(tenant_id="tenant-a"))
    tenant_b = store.write(value, **_identity(tenant_id="tenant-b"))

    # Assert
    assert tenant_a.ref != tenant_b.ref
    assert _path(root, tenant_a).parts[-5] == "tenant-a"
    assert _path(root, tenant_b).parts[-5] == "tenant-b"
    assert store.read(tenant_a.ref) == value
    assert store.read(tenant_b.ref) == value
    assert len(_files(root)) == 2


@pytest.mark.parametrize("kind", ["", "bad-kind", "bad/kind", "two words", "dot.kind"])
def test_invalid_artifact_kind_is_rejected_without_writing(
    tmp_path: Path, kind: str
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)

    # Act/Assert
    with pytest.raises(ValueError, match="artifact kind"):
        store.write({}, **_identity(kind=kind))
    assert _files(root) == []


@pytest.mark.parametrize(
    "reference",
    [
        "",
        "artifact://",
        "artifact:///",
        "https://example.test/artifact.json",
        "artifact:///../outside.json",
        "artifact:///%2E%2E/outside.json",
        "artifact:///tenant/..%2Foutside.json",
        "artifact:////tmp/outside.json",
    ],
)
def test_invalid_or_escaping_artifact_reference_is_rejected(
    tmp_path: Path, reference: str
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")

    # Act/Assert
    with pytest.raises(ValueError):
        store.read(reference)


@pytest.mark.parametrize("directory_link", [True, False])
def test_symlink_artifact_reference_cannot_escape_root(
    tmp_path: Path, directory_link: bool
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret.json"
    secret.write_text('{"secret":true}', encoding="utf-8")
    if directory_link:
        (root / "linked").symlink_to(outside, target_is_directory=True)
        reference = "artifact:///linked/secret.json"
    else:
        (root / "linked.json").symlink_to(secret)
        reference = "artifact:///linked.json"

    # Act/Assert
    with pytest.raises(ValueError, match="escapes the artifact root"):
        store.read(reference)


@pytest.mark.parametrize("corrupted", [b"{not-json", b"\xff\xfe"])
def test_corrupt_artifact_is_not_returned_as_valid_json(
    tmp_path: Path, corrupted: bytes
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    reference = store.write({"value": "original"}, **_identity())
    _path(root, reference).write_bytes(corrupted)

    # Act/Assert
    with pytest.raises(ValueError):
        store.read(reference.ref)


def test_missing_artifact_raises_file_not_found(tmp_path: Path) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    reference = store.write({"value": "original"}, **_identity())
    _path(root, reference).unlink()

    # Act/Assert
    with pytest.raises(FileNotFoundError):
        store.read(reference.ref)


def test_concurrent_identical_writers_leave_one_complete_artifact(
    tmp_path: Path,
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    workers = 6
    barrier = Barrier(workers)
    value = {"value": "same"}

    def write() -> ArtifactRef:
        barrier.wait(timeout=2)
        return store.write(value, **_identity())

    # Act
    with ThreadPoolExecutor(max_workers=workers) as pool:
        references = list(pool.map(lambda _: write(), range(workers)))

    # Assert
    assert len(set(references)) == 1
    assert len(_files(root)) == 1
    assert store.read(references[0].ref) == value


def test_concurrent_distinct_writers_keep_each_content_addressed_artifact(
    tmp_path: Path,
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    workers = 6
    barrier = Barrier(workers)

    def write(index: int) -> ArtifactRef:
        barrier.wait(timeout=2)
        return store.write({"value": index}, **_identity())

    # Act
    with ThreadPoolExecutor(max_workers=workers) as pool:
        references = list(pool.map(write, range(workers)))

    # Assert
    assert len({reference.ref for reference in references}) == workers
    assert len(_files(root)) == workers
    for index, reference in enumerate(references):
        assert store.read(reference.ref) == {"value": index}


def test_replace_failure_cleans_up_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)

    def fail_replace(source: str, destination: str) -> None:
        raise OSError("injected replace failure")

    monkeypatch.setattr(artifacts_module.os, "replace", fail_replace)

    # Act/Assert
    with pytest.raises(OSError, match="injected replace failure"):
        store.write({"value": "uncommitted"}, **_identity())
    assert _files(root) == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG-001: artifact write follows a symlinked tenant parent outside the root",
)
def test_symlinked_write_parent_cannot_escape_root(tmp_path: Path) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "tenant-a").symlink_to(outside, target_is_directory=True)

    # Act
    try:
        reference = store.write({"value": "confined"}, **_identity())
    except ValueError:
        # Rejecting a symlinked write parent is a valid confinement boundary.
        return

    # Assert
    destination = _path(root, reference).resolve()
    assert root.resolve() in destination.parents
    assert store.read(reference.ref) == {"value": "confined"}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-001: write-side identity handling accepts dot segments and encoded "
        "separators that can escape the root or produce unreadable references"
    ),
)
@pytest.mark.parametrize("component", ["tenant_id", "run_id", "node_id"])
@pytest.mark.parametrize("value", ["..", "../escape", "a/b"])
def test_accepted_identity_component_produces_confined_readable_round_trip(
    tmp_path: Path, component: str, value: str
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    identity = _identity(**{component: value})

    # Act
    try:
        reference = store.write({"value": "confined"}, **identity)
    except ValueError:
        # Rejecting an unsafe identity is a valid confinement boundary.
        return

    # Assert
    destination = _path(root, reference).resolve()
    assert root.resolve() in destination.parents
    assert store.read(reference.ref) == {"value": "confined"}
