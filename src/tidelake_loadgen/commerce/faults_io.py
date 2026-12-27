"""결함 레코드를 CDC 토픽에 보내는 Kafka와 스키마 레지스트리 어댑터. 판정 로직은 두지 않는다.

실제 클러스터에서의 검증은 메인 레포의 e2e(CDCOPS-R5)가 한다.
"""

from typing import Any

from confluent_kafka import KafkaError, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from tidelake_loadgen.commerce.faults import ChangeRecord, Sent, SubjectNotRegisteredError
from tidelake_loadgen.config import Settings

NOT_FOUND = 404
FLUSH_TIMEOUT_SECONDS = 60.0


class KafkaFaultSink:
    def __init__(self, settings: Settings) -> None:
        self._registry = SchemaRegistryClient(
            {
                "url": settings.registry_url,
                "basic.auth.user.info": f"{settings.registry_user}:{settings.registry_password}",
                "ssl.ca.location": settings.registry_ca_file,
            }
        )
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "SCRAM-SHA-512",
                "sasl.username": settings.kafka_user,
                "sasl.password": settings.kafka_password,
                "ssl.ca.location": settings.kafka_ca_file,
                "enable.idempotence": True,
            }
        )
        self._serializers: dict[str, AvroSerializer] = {}
        self._acked = 0
        self._failed = 0

    def prepare(self, topics: list[str]) -> None:
        for topic in topics:
            subject = f"{topic}-value"
            try:
                latest = self._registry.get_latest_version(subject)
            except SchemaRegistryError as error:
                if error.http_status_code == NOT_FOUND:
                    raise SubjectNotRegisteredError(subject) from error
                raise
            # 생산자는 스키마를 등록하지 않는다. 주제의 최신 스키마 번호를 붙여 쓴다(design 015).
            self._serializers[topic] = AvroSerializer(
                self._registry,
                latest.schema.schema_str,
                conf={"auto.register.schemas": False, "use.latest.version": True},
            )

    def serialize(self, topic: str, record: ChangeRecord) -> bytes:
        serializer = self._serializers.get(topic)
        if serializer is None:
            raise RuntimeError(f"prepare()에 {topic}을 먼저 넘긴다")
        value = serializer(dict(record), SerializationContext(topic, MessageField.VALUE))
        if value is None:
            raise RuntimeError("직렬화 결과가 비었다")
        return bytes(value)

    def _on_delivery(self, error: KafkaError | None, _message: Any) -> None:
        if error is None:
            self._acked += 1
        else:
            self._failed += 1

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._producer.produce(
                    topic, key=key.encode(), value=value, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                # 보내는 쪽 큐가 찼다. 전달 콜백을 처리해 자리를 만든다.
                self._producer.poll(0.5)
        self._producer.poll(0)

    def finish(self) -> Sent:
        # 제한 시간 안에 확인받지 못한 것은 실패로 센다.
        remaining = self._producer.flush(FLUSH_TIMEOUT_SECONDS)
        return Sent(acked=self._acked, failed=self._failed + remaining)
