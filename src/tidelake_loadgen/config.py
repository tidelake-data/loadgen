"""접속 설정. 진입점에서 한 번 읽는다. 환경변수 이름은 .env.example에 있다."""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    kafka_bootstrap: str
    kafka_ca_file: str
    kafka_user: str
    kafka_password: str
    registry_url: str
    registry_ca_file: str
    registry_user: str
    registry_password: str

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        return cls(
            kafka_bootstrap=env["KAFKA_BOOTSTRAP_SERVERS"],
            kafka_ca_file=env["KAFKA_CA_FILE"],
            kafka_user=env["KAFKA_USER"],
            kafka_password=env["KAFKA_PASSWORD"],
            registry_url=env["SCHEMA_REGISTRY_URL"],
            registry_ca_file=env["SCHEMA_REGISTRY_CA_FILE"],
            registry_user=env["SCHEMA_REGISTRY_USER"],
            registry_password=env["SCHEMA_REGISTRY_PASSWORD"],
        )


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    """원천 DB(PostgreSQL)의 접속 정보. TLS로만 붙는다."""

    host: str
    port: int
    name: str
    user: str
    password: str
    ca_file: str

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "DatabaseSettings":
        return cls(
            host=env["COMMERCE_DB_HOST"],
            port=int(env["COMMERCE_DB_PORT"]),
            name=env["COMMERCE_DB_NAME"],
            user=env["COMMERCE_DB_USER"],
            password=env["COMMERCE_DB_PASSWORD"],
            ca_file=env["COMMERCE_DB_CA_FILE"],
        )
