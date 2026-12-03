from pathlib import Path
import pytest
from app.config import AppConfig, find_config_path, load_config


def test_default_config_loading():
    config = load_config()
    assert isinstance(config, AppConfig)
    assert config.app.name == "self-healing-storage"
    assert config.app.env == "development"

    # Scale-out: 15 nodes in 3 racks of 5
    assert len(config.nodes) == 15
    node_ids = [n.id for n in config.nodes]
    assert node_ids == [f"node-{i}" for i in range(1, 16)]
    racks = [n.rack for n in config.nodes]
    assert racks == ["rack-A"] * 5 + ["rack-B"] * 5 + ["rack-C"] * 5

    # 127.0.0.1 bindings, one port per node (used by the s3 backend / docker compose)
    for i, node in enumerate(config.nodes, start=1):
        assert node.endpoint_url == f"http://127.0.0.1:{9000 + i}"
        assert node.virtual_capacity_bytes == 64 * 1024 * 1024

    # Transfer engine defaults for the live demo
    assert config.storage.backend in ("local", "s3", "memory")
    assert config.transfer.chunk_size_bytes == 64 * 1024
    assert config.transfer.inter_rack_bandwidth_bps < config.transfer.intra_rack_bandwidth_bps


def test_policy_and_threshold_config():
    config = load_config()
    assert config.policy.default_replica_count == 2
    assert config.policy.reserve_margin_bytes == 8 * 1024 * 1024
    assert config.policy.reserve_margin_ratio == 0.10
    assert config.policy.max_destination_risk == 0.5
    assert config.policy.max_destination_load == 0.8
    assert config.policy.gamma == 0.0
    assert config.thresholds.risk_threshold == 0.7
    assert config.weights.w1_criticality == 0.40
    assert config.weights.w2_access_frequency == 0.20
    assert config.weights.w3_node_risk == 0.25
    assert config.weights.w4_redundancy == 0.15


def test_missing_config_raises():
    with pytest.raises(FileNotFoundError):
        load_config(config_path="/nonexistent/path/config.yaml")


def test_env_override(monkeypatch):
    monkeypatch.setenv("MINIO_ROOT_USER", "custom_admin")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "custom_secret")
    config = load_config()
    for node in config.nodes:
        assert node.access_key == "custom_admin"
        assert node.secret_key == "custom_secret"
