"""Paths and storage format settings."""
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    base_dir: Path = Path("data")
    table_format: str = "delta"  # "delta" (default) or "parquet" (no Delta jars needed)

    @property
    def raw_dir(self) -> Path:
        return self.base_dir / "raw"

    @property
    def report_path(self) -> Path:
        return Path("docs") / "quality_report.md"

    def table_path(self, layer: str, name: str) -> str:
        return str(self.base_dir / layer / name)

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            base_dir=Path(os.getenv("LAKEHOUSE_DIR", "data")),
            table_format=os.getenv("TABLE_FORMAT", "delta"),
        )
