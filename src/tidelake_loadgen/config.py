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
        return cls._with_kafka_account(env, "KAFKA_USER", "KAFKA_PASSWORD")

    @classmethod
    def for_cdc_fault(cls, env: Mapping[str, str]) -> "Settings":
        """결함 주입 계정(`cdc-fault`)으로 CDC 토픽에 쓴다(CDCOPS-R3, R4).

        이벤트를 보내는 `loadgen` 계정에 CDC 토픽의 쓰기 권한을 주지 않기 위해서다.
        레지스트리는 조회만 하므로 `loadgen`의 레지스트리 계정을 그대로 쓴다.
        """
        return cls._with_kafka_account(env, "CDC_FAULT_KAFKA_USER", "CDC_FAULT_KAFKA_PASSWORD")

    @classmethod
    def _with_kafka_account(
        cls, env: Mapping[str, str], user_name: str, password_name: str
    ) -> "Settings":
        return cls(
            kafka_bootstrap=env["KAFKA_BOOTSTRAP_SERVERS"],
            kafka_ca_file=env["KAFKA_CA_FILE"],
            kafka_user=env[user_name],
            kafka_password=env[password_name],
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
        return cls._with_account(env, "COMMERCE_DB_USER", "COMMERCE_DB_PASSWORD")

    @classmethod
    def for_migrator(cls, env: Mapping[str, str]) -> "DatabaseSettings":
        """테이블 정의를 바꾸는 계정(`migrator`, CDC-R2, CDCOPS-R6).

        서비스의 마이그레이션 도구를 대신한다.
        """
        return cls._with_account(env, "COMMERCE_DB_MIGRATOR_USER", "COMMERCE_DB_MIGRATOR_PASSWORD")

    @classmethod
    def _with_account(
        cls, env: Mapping[str, str], user_name: str, password_name: str
    ) -> "DatabaseSettings":
        return cls(
            host=env["COMMERCE_DB_HOST"],
            port=int(env["COMMERCE_DB_PORT"]),
            name=env["COMMERCE_DB_NAME"],
            user=env[user_name],
            password=env[password_name],
            ca_file=env["COMMERCE_DB_CA_FILE"],
        )
