import os
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from thesis_ingest.config import PROJECT_ROOT, Settings


def restore_output_acl(path: Path) -> None:
    """Unmask inherited POSIX grants that tempfile hides with 0700 or 0600."""
    if hasattr(os, "listxattr") and "system.posix_acl_access" in os.listxattr(path, follow_symlinks=False):
        path.chmod(0o770 if path.is_dir() else 0o660)


class LocalStorage:
    def __init__(self, root: Path, fallback_roots: tuple[Path, ...] = (), scheme: str = "bronze"):
        self.root = self._absolute(root)
        self.roots = tuple(dict.fromkeys((self.root, *(self._absolute(item) for item in fallback_roots))))
        self.scheme = scheme

    @staticmethod
    def _absolute(root: Path) -> Path:
        value = Path(root).expanduser()
        return value if value.is_absolute() else PROJECT_ROOT / value

    @staticmethod
    def _rel(rel: str) -> PurePosixPath:
        if not rel or "\\" in rel:
            raise ValueError("storage paths must be non-empty POSIX paths")
        p = PurePosixPath(rel)
        if p.is_absolute() or ".." in p.parts:
            raise ValueError("storage path traversal or absolute path rejected")
        return p

    def dataset_dir(self, dataset_id: str) -> Path:
        self._rel(dataset_id)
        return self.root / dataset_id

    def resolve_dataset_dir(self, dataset_id: str) -> Path:
        self._rel(dataset_id)
        directories = [root / dataset_id for root in self.roots]
        for directory in directories:
            if directory.is_dir() and next(directory.iterdir(), None) is not None:
                return directory
        return next((directory for directory in directories if directory.is_dir()), directories[0])

    def dataset_files(self, dataset_id: str, rel_dir: str = "") -> list[tuple[str, Path]]:
        """List a merged view of a dataset tree, preferring bucket copies per relative path."""
        self._rel(dataset_id)
        relative = self._rel(rel_dir) if rel_dir else PurePosixPath()
        found: dict[str, Path] = {}
        for root in self.roots:
            dataset_root = root / dataset_id
            search_root = dataset_root / Path(*relative.parts) if relative.parts else dataset_root
            if not search_root.exists():
                continue
            paths = [search_root] if search_root.is_file() else sorted(search_root.rglob("*"))
            for path in paths:
                if path.is_file():
                    rel_path = path.relative_to(dataset_root).as_posix()
                    found.setdefault(rel_path, path)
        return sorted(found.items())

    def uri(self, dataset_id: str, rel: str) -> str:
        self._rel(dataset_id)
        return f"{self.scheme}://{dataset_id}/{self._rel(rel).as_posix()}"

    def _paths(self, uri: str) -> tuple[Path, ...]:
        parsed = urlsplit(uri)
        if parsed.scheme != self.scheme or not parsed.netloc:
            raise ValueError(f"expected {self.scheme}://<dataset>/<relative-path>")
        self._rel(parsed.netloc)
        rel = self._rel(parsed.path.lstrip("/"))
        return tuple(root / parsed.netloc / Path(*rel.parts) for root in self.roots)

    def paths(self, uri: str) -> tuple[Path, ...]:
        """List candidate paths in priority order without requiring any to exist."""
        return self._paths(uri)

    def path(self, uri: str) -> Path:
        """Return the first existing copy (GCS first), or the preferred write path."""
        paths = self._paths(uri)
        return next((path for path in paths if path.exists()), paths[0])

    def resolve(self, uri: str) -> Path:
        """Resolve existing data, preferring the mounted GCS copy then local fallback."""
        paths = self._paths(uri)
        dataset_id = urlsplit(uri).netloc
        for path in paths:
            if path.exists():
                if not self.contains_dataset(path, dataset_id):
                    raise ValueError(f"Storage path for {uri} escapes its configured roots")
                return path
        raise FileNotFoundError(f"Missing data for {uri}; checked the GCS bucket and local storage")

    def contains(self, path: Path) -> bool:
        resolved = path.resolve()
        return any(resolved.is_relative_to(root.resolve()) for root in self.roots)

    def contains_dataset(self, path: Path, dataset_id: str) -> bool:
        self._rel(dataset_id)
        resolved = path.resolve()
        for root in self.roots:
            dataset_root = (root / dataset_id).resolve()
            if resolved.is_relative_to(dataset_root):
                return True
        return False

    def ensure(self, uri: str) -> Path:
        paths = self._paths(uri)
        # Existing bucket data wins; new files are written to the preferred root.
        path = next((candidate for candidate in paths if candidate.exists()), paths[0])
        path.parent.mkdir(parents=True, exist_ok=True)
        return path


def _configured_root(settings: Settings, layer: str) -> Path:
    return Path(getattr(settings, f"{layer}_root"))


def _local_root(settings: Settings, layer: str) -> Path:
    value = getattr(settings, f"local_{layer}_root", None)
    return Path(value) if value else PROJECT_ROOT / layer


def _roots(settings: Settings, layer: str) -> tuple[Path, ...]:
    roots: list[Path] = []
    mount = settings.gcs_bucket_mount
    if mount:
        bucket_mount = Path(mount).expanduser()
        if os.path.ismount(bucket_mount):
            roots.append(bucket_mount / layer)
    # In Airflow's GCS overlay this configured root is itself the bucket mount.
    roots.extend((_configured_root(settings, layer), _local_root(settings, layer)))
    return tuple(dict.fromkeys(LocalStorage._absolute(root) for root in roots))


def preferred_root(settings: Settings, layer: str) -> Path:
    """Pick GCS when its FUSE mount is active; otherwise use the configured root."""
    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError(f"unknown data layer: {layer}")
    roots = _roots(settings, layer)
    return roots[0]


def make_layer_storage(settings: Settings, layer: str) -> LocalStorage:
    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError(f"unknown data layer: {layer}")
    roots = _roots(settings, layer)
    return LocalStorage(roots[0], roots[1:], scheme=layer)


def make_storage(settings: Settings) -> LocalStorage:
    if settings.bronze_backend != "local":
        raise ValueError(f"unsupported bronze backend: {settings.bronze_backend}")
    return make_layer_storage(settings, "bronze")
