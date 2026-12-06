"""Pluggable storage and Spark configuration for local and ADLS Gen2 execution."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_BATCH_DATES: tuple[str, ...] = ("2026-12-01", "2026-12-02", "2026-12-03")


@dataclass(frozen=True)
class PipelineConfig:
    """Central configuration supporting local filesystem and Azure ADLS Gen2."""

    storage_backend: str = "local"
    local_data_dir: Path = Path("data")
    table_format: str = "parquet"
    spark_master: str = "local[*]"
    spark_app_name: str = "medallion-lakehouse-etl"

    # Azure Data Lake Storage Gen2 settings
    adls_account_name: str = ""
    adls_container_name: str = "lakehouse"
    adls_base_path: str = "medallion"
    azure_tenant_id: str = ""
    azure_client_id: str = ""
    azure_client_secret: str = ""
    databricks_managed_identity: bool = False

    def __post_init__(self) -> None:
        if self.storage_backend not in {"local", "adls"}:
            raise ValueError(
                f"Unsupported STORAGE_BACKEND='{self.storage_backend}'. Expected 'local' or 'adls'."
            )
        if self.table_format not in {"parquet", "delta"}:
            raise ValueError(
                f"Unsupported TABLE_FORMAT='{self.table_format}'. Expected 'parquet' or 'delta'."
            )
        if self.storage_backend == "adls":
            if not self.adls_account_name:
                raise ValueError("ADLS_ACCOUNT_NAME must be set when STORAGE_BACKEND=adls.")
            if not self.databricks_managed_identity:
                missing = [
                    name
                    for name, val in (
                        ("AZURE_TENANT_ID", self.azure_tenant_id),
                        ("AZURE_CLIENT_ID", self.azure_client_id),
                        ("AZURE_CLIENT_SECRET", self.azure_client_secret),
                    )
                    if not val
                ]
                if missing:
                    raise ValueError(
                        "Missing ADLS OAuth credentials: "
                        f"{', '.join(missing)}. Set DATABRICKS_MANAGED_IDENTITY=true "
                        "if using cluster-managed identity."
                    )

    @classmethod
    def from_env(cls, env_file: str | Path | None = None) -> PipelineConfig:
        """Load configuration from environment variables (and optional .env file)."""
        load_dotenv(dotenv_path=env_file, override=False)
        return cls(
            storage_backend=os.getenv("STORAGE_BACKEND", "local").strip().lower(),
            local_data_dir=Path(os.getenv("LOCAL_DATA_DIR", "data")),
            table_format=os.getenv("TABLE_FORMAT", "parquet").strip().lower(),
            spark_master=os.getenv("SPARK_MASTER", "local[*]").strip(),
            spark_app_name=os.getenv("SPARK_APP_NAME", "medallion-lakehouse-etl").strip(),
            adls_account_name=os.getenv("ADLS_ACCOUNT_NAME", "").strip(),
            adls_container_name=os.getenv("ADLS_CONTAINER_NAME", "lakehouse").strip(),
            adls_base_path=os.getenv("ADLS_BASE_PATH", "medallion").strip("/"),
            azure_tenant_id=os.getenv("AZURE_TENANT_ID", "").strip(),
            azure_client_id=os.getenv("AZURE_CLIENT_ID", "").strip(),
            azure_client_secret=os.getenv("AZURE_CLIENT_SECRET", "").strip(),
            databricks_managed_identity=(
                os.getenv("DATABRICKS_MANAGED_IDENTITY", "false").strip().lower() == "true"
            ),
        )

    @property
    def base_uri(self) -> str:
        """Return root storage URI for local filesystem or ADLS Gen2."""
        if self.storage_backend == "local":
            return self.local_data_dir.resolve().as_posix()
        base = f"abfss://{self.adls_container_name}@{self.adls_account_name}.dfs.core.windows.net"
        return f"{base}/{self.adls_base_path}" if self.adls_base_path else base

    def join_uri(self, *parts: str) -> str:
        """Join storage path segments cleanly without mangling URI schemes."""
        cleaned = [part.strip("/\\") for part in parts if part and part.strip("/\\")]
        if self.storage_backend == "local":
            return Path(self.local_data_dir.resolve(), *cleaned).as_posix()
        return "/".join([self.base_uri, *cleaned])

    def raw_path(self, batch_date: str, filename: str) -> str:
        return self.join_uri("raw", batch_date, filename)

    def bronze_path(self, table_name: str) -> str:
        return self.join_uri("bronze", table_name)

    def silver_path(self, table_name: str) -> str:
        return self.join_uri("silver", table_name)

    def quarantine_path(self, table_name: str) -> str:
        return self.join_uri("quarantine", table_name)

    def gold_path(self, table_name: str) -> str:
        return self.join_uri("gold", table_name)

    def spark_hadoop_conf(self) -> dict[str, str]:
        """Return Hadoop/Spark configuration entries required for ADLS Gen2 OAuth."""
        if self.storage_backend != "adls" or self.databricks_managed_identity:
            return {}
        fqdn = f"{self.adls_account_name}.dfs.core.windows.net"
        return {
            f"spark.hadoop.fs.azure.account.auth.type.{fqdn}": "OAuth",
            f"spark.hadoop.fs.azure.account.oauth.provider.type.{fqdn}": (
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
            ),
            f"spark.hadoop.fs.azure.account.oauth2.client.id.{fqdn}": self.azure_client_id,
            f"spark.hadoop.fs.azure.account.oauth2.client.secret.{fqdn}": self.azure_client_secret,
            f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{fqdn}": (
                f"https://login.microsoftonline.com/{self.azure_tenant_id}/oauth2/token"
            ),
        }
