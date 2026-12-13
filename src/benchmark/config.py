"""Đọc cấu hình thực nghiệm đánh giá khả năng mở rộng (Tuần 12 - 13)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Tuple


@dataclass(frozen=True)
class ScenarioSpec:
    code: str
    label: str
    stations: int
    interval_s: float
    kafka_partitions: int
    target_rate_rps: float


@dataclass
class StreamingBenchConfig:
    duration_s: float = 90.0
    speedup: float = 1.0
    seed: int = 42
    trigger_interval: str = "10 seconds"
    max_files_per_trigger: int = 200
    drain_timeout_s: float = 120.0
    kafka_topic_prefix: str = "aq.telemetry.bench_live"


@dataclass
class VolumeBenchConfig:
    duration_s: float = 3600.0
    speedup: float = 0.0
    seed: int = 42
    start_time: str = "2026-12-10T01:00:00Z"
    kafka_topic_prefix: str = "aq.telemetry.bench_vol"
    max_offsets_per_trigger: int = 200000
    max_files_per_trigger: int = 200


@dataclass
class CompactionScaleConfig:
    stations: int = 50
    num_batches: int = 15
    rows_per_station_per_batch: int = 100
    start_time: str = "2026-12-10T01:00:00Z"
    interval_s: float = 0.5
    seed: int = 42


@dataclass
class SchemaEvolutionBenchConfig:
    stations: int = 5
    packets_per_phase: int = 500
    interval_s: float = 5.0
    seed: int = 42
    start_time: str = "2026-12-11T00:00:00Z"
    v1_ver: str = "1.0"
    v2_ver: str = "2.0"
    extra_sensors: Tuple[str, ...] = ("pm1", "voc")
    extra_bounds: Dict[str, Tuple[float, float]] = field(
        default_factory=lambda: {"pm1": (0.0, 5000.0), "voc": (0.0, 10000.0)}
    )


@dataclass
class TrinoBenchConfig:
    host: str = "trino"
    port: int = 8080
    user: str = "serving_admin"
    delta_catalog: str = "delta"
    bench_schema: str = "bench"
    s3_bucket: str = "lakehouse"
    warmup_runs: int = 1
    timed_runs: int = 5

    @property
    def trino_url(self) -> str:
        return f"http://{self.host}:{self.port}"


@dataclass
class BenchmarkConfig:
    s3_prefix: str = "experiments/week12_13"
    simulator_config_path: str = "config/simulator.yaml"
    bronze_config_path: str = "config/bronze.yaml"
    silver_config_path: str = "config/silver.yaml"
    gold_config_path: str = "config/gold.yaml"
    kafka_bootstrap: str = "kafka:9092"
    mqtt_host: str = "mosquitto"
    mqtt_port: int = 1883
    mqtt_prefix: str = "bench"
    scenarios: Dict[str, ScenarioSpec] = field(default_factory=dict)
    streaming: StreamingBenchConfig = field(default_factory=StreamingBenchConfig)
    volume: VolumeBenchConfig = field(default_factory=VolumeBenchConfig)
    compaction_s2: CompactionScaleConfig = field(default_factory=CompactionScaleConfig)
    compaction_s0: CompactionScaleConfig = field(
        default_factory=lambda: CompactionScaleConfig(stations=5, interval_s=5.0)
    )
    schema_evolution: SchemaEvolutionBenchConfig = field(default_factory=SchemaEvolutionBenchConfig)
    trino: TrinoBenchConfig = field(default_factory=TrinoBenchConfig)


def load_benchmark_config(path: str = "config/benchmark.yaml") -> BenchmarkConfig:
    import yaml

    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    cfg = BenchmarkConfig(
        s3_prefix=str(raw.get("s3_prefix", "experiments/week12_13")).strip("/"),
        simulator_config_path=str(raw.get("simulator_config_path", "config/simulator.yaml")),
        bronze_config_path=str(raw.get("bronze_config_path", "config/bronze.yaml")),
        silver_config_path=str(raw.get("silver_config_path", "config/silver.yaml")),
        gold_config_path=str(raw.get("gold_config_path", "config/gold.yaml")),
        kafka_bootstrap=str(raw.get("kafka_bootstrap", "kafka:9092")),
        mqtt_host=str(raw.get("mqtt_host", "mosquitto")),
        mqtt_port=int(raw.get("mqtt_port", 1883)),
        mqtt_prefix=str(raw.get("mqtt_prefix", "bench")),
    )

    for code, sc in (raw.get("scenarios") or {}).items():
        c = str(code).upper()
        cfg.scenarios[c] = ScenarioSpec(
            code=c,
            label=str(sc.get("label", c)),
            stations=int(sc["stations"]),
            interval_s=float(sc["interval_s"]),
            kafka_partitions=int(sc.get("kafka_partitions", 5)),
            target_rate_rps=float(sc["target_rate_rps"]),
        )

    st = raw.get("streaming") or {}
    cfg.streaming = StreamingBenchConfig(
        duration_s=float(st.get("duration_s", 90.0)),
        speedup=float(st.get("speedup", 1.0)),
        seed=int(st.get("seed", 42)),
        trigger_interval=str(st.get("trigger_interval", "10 seconds")),
        max_files_per_trigger=int(st.get("max_files_per_trigger", 200)),
        drain_timeout_s=float(st.get("drain_timeout_s", 120.0)),
        kafka_topic_prefix=str(st.get("kafka_topic_prefix", "aq.telemetry.bench_live")),
    )

    vol = raw.get("volume") or {}
    cfg.volume = VolumeBenchConfig(
        duration_s=float(vol.get("duration_s", 3600.0)),
        speedup=float(vol.get("speedup", 0.0)),
        seed=int(vol.get("seed", 42)),
        start_time=str(vol.get("start_time", "2026-12-10T01:00:00Z")),
        kafka_topic_prefix=str(vol.get("kafka_topic_prefix", "aq.telemetry.bench_vol")),
        max_offsets_per_trigger=int(vol.get("max_offsets_per_trigger", 200000)),
        max_files_per_trigger=int(vol.get("max_files_per_trigger", 200)),
    )

    comp = raw.get("compaction") or {}
    if "s2" in comp:
        c2 = comp["s2"]
        cfg.compaction_s2 = CompactionScaleConfig(
            stations=int(c2.get("stations", 50)),
            num_batches=int(c2.get("num_batches", 15)),
            rows_per_station_per_batch=int(c2.get("rows_per_station_per_batch", 100)),
            start_time=str(c2.get("start_time", "2026-12-10T01:00:00Z")),
            interval_s=float(c2.get("interval_s", 0.5)),
            seed=int(c2.get("seed", 42)),
        )
    if "s0" in comp:
        c0 = comp["s0"]
        cfg.compaction_s0 = CompactionScaleConfig(
            stations=int(c0.get("stations", 5)),
            num_batches=int(c0.get("num_batches", 15)),
            rows_per_station_per_batch=int(c0.get("rows_per_station_per_batch", 100)),
            start_time=str(c0.get("start_time", "2026-12-10T01:00:00Z")),
            interval_s=float(c0.get("interval_s", 5.0)),
            seed=int(c0.get("seed", 42)),
        )

    se = raw.get("schema_evolution") or {}
    cfg.schema_evolution = SchemaEvolutionBenchConfig(
        stations=int(se.get("stations", 5)),
        packets_per_phase=int(se.get("packets_per_phase", 500)),
        interval_s=float(se.get("interval_s", 5.0)),
        seed=int(se.get("seed", 42)),
        start_time=str(se.get("start_time", "2026-12-11T00:00:00Z")),
        v1_ver=str(se.get("v1_ver", "1.0")),
        v2_ver=str(se.get("v2_ver", "2.0")),
        extra_sensors=tuple(str(x) for x in (se.get("extra_sensors") or ("pm1", "voc"))),
        extra_bounds={
            str(k): (float(v[0]), float(v[1]))
            for k, v in (se.get("extra_bounds") or {"pm1": [0.0, 5000.0], "voc": [0.0, 10000.0]}).items()
        },
    )

    tr = raw.get("trino") or {}
    tb = raw.get("trino_benchmark") or {}
    cfg.trino = TrinoBenchConfig(
        host=str(os.environ.get("TRINO_HOST") or tr.get("host", "trino")),
        port=int(os.environ.get("TRINO_PORT") or tr.get("port", 8080)),
        user=str(tr.get("user", "serving_admin")),
        delta_catalog=str(tr.get("delta_catalog", "delta")),
        bench_schema=str(tr.get("bench_schema", "bench")),
        s3_bucket=str(os.environ.get("S3_BUCKET") or tr.get("s3_bucket", "lakehouse")),
        warmup_runs=int(tb.get("warmup_runs", 1)),
        timed_runs=int(tb.get("timed_runs", 5)),
    )

    if os.environ.get("KAFKA_BOOTSTRAP"):
        cfg.kafka_bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    if os.environ.get("MQTT_HOST"):
        cfg.mqtt_host = os.environ["MQTT_HOST"]
    if os.environ.get("MQTT_PORT"):
        cfg.mqtt_port = int(os.environ["MQTT_PORT"])

    return cfg
