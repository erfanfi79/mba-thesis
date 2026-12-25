"""Bounded acquisition tests with locally controlled inventory and fetches."""

from datetime import date
from hashlib import sha256

from research_pipeline.providers import selection
from research_pipeline.s3 import Object


def test_bounded_fetch_reserves_probe_and_transfer_budget(tmp_path, monkeypatch):
    objects = [
        Object(key, size, "v1", "", "messages")
        for key, size in (("msg0.csv", 10), ("msg1.csv", 25), ("msg2.csv", 12))
    ]
    downloads = []
    cached = tmp_path / "msg0"
    cached.write_bytes(b"0123456789")

    class Archive:
        def previous(self, url, version):
            if url.endswith("/msg0.csv"):
                return {
                    "local_path": "msg0",
                    "sha256": sha256(cached.read_bytes()).hexdigest(),
                }
            return None

    class Store:
        bucket = "bucket"

        def inventory(self, **_):
            return objects

    class Provider:
        root = tmp_path
        archive = Archive()
        s3 = Store()

        def download_objects(self, group, **_):
            downloads.extend(obj.key for obj in group)
            return [{"local_path": obj.key} for obj in group]

    monkeypatch.setattr(selection, "HistoricalS3Provider", lambda *a, **k: Provider())
    monkeypatch.setattr(
        selection,
        "probe_inventory",
        lambda s3, selected, **k: [
            {"key": obj.key, "etag": obj.etag, "probes": []} for obj in selected
        ],
    )
    archive = selection.BoundedArchive(
        tmp_path, {"bucket": "bucket", "prefix": "prefix"}, 76
    )
    catalogue = archive.catalogue(tmp_path / "catalogue.json", width=1, workers=1)
    assert archive.bytes_reserved == 54
    assert [row["local_path"] for row in archive.fetch(catalogue)] == [
        "msg0",
        "msg2.csv",
    ]
    assert downloads == ["msg2.csv"]
    assert archive.bytes_reserved == 66
    assert archive.errors == [{"key": "msg1.csv", "reason": "budget_exhausted"}]


def test_catalogue_prioritizes_dated_fragments_and_exact_target_ids():
    metadata = [
        {
            "key": f"features{i}",
            "group": "feature_wo_messages",
            "probes": [{"times_by_id_width": {"9": [value, value]}}],
        }
        for i, value in enumerate(
            ["2021-01-01", "2021-01-04", "2021-01-08", "2021-02-01"]
        )
    ]
    assert [
        row["key"]
        for row in selection.metadata_candidates(
            metadata, date(2021, 1, 3), date(2021, 1, 5)
        )
    ] == ["features1", "features0", "features2"]
    bodies = [
        {"key": f"body{i}", "group": "messages", "probes": [{"first_id": value}]}
        for i, value in enumerate(["1500", "200", "3500"])
    ]
    assert (
        selection.body_candidates(bodies, {"201", "208", "3500"})[0]["key"] == "body1"
    )
    assert not selection.body_candidates(bodies, set())


def test_notebook_live_workflow_uses_one_bounded_fetch_for_both_issuers(
    tmp_path, monkeypatch
):
    import shutil
    from pathlib import Path

    from research_pipeline.acquisition import Archive
    from research_pipeline.config import StudyConfig
    from research_pipeline.providers.sec import SECProvider
    from research_pipeline.study import data as workflow
    from research_pipeline.study.fixtures import FixtureSources
    from research_pipeline.study.manifests import source_summary

    shutil.copytree(Path(__file__).resolve().parents[1] / "config", tmp_path / "config")
    fixture = FixtureSources(tmp_path / "fixture")
    stages = []
    objects = [
        {
            "key": "public/feature_wo_messages/meta.csv",
            "group": "feature_wo_messages",
            "probes": [{"times_by_id_width": {"16": ["2022-01-04", "2022-01-12"]}}],
        },
        {
            "key": "public/messages/text.csv",
            "group": "messages",
            "probes": [{"first_id": "9007199254740993"}],
        },
    ]

    class Store:
        def __init__(self, root, settings, budget):
            self.root = root
            self.budget = budget
            self.bytes_reserved = 0
            self.errors = []

        def catalogue(self, path, width, workers):
            return objects

        def fetch(self, candidates, *, stage_ceiling=None):
            stages.append(([row["group"] for row in candidates], stage_ceiling))
            return [
                Archive(self.root).capture(
                    "Fake S3",
                    "s3://example/" + row["key"],
                    Path("fixture") / row["group"],
                    "demo.csv",
                    lambda row=row: [
                        (fixture.csv_root / row["group"] / "demo.csv").read_bytes()
                    ],
                    key=row["key"],
                )
                for row in candidates
            ]

    monkeypatch.setattr(workflow, "BoundedArchive", Store)
    monkeypatch.setattr(
        workflow,
        "SECProvider",
        lambda root, agent: SECProvider(
            root,
            "Synthetic fixture research@example.invalid",
            fixture.sec,
        ),
    )
    settings = StudyConfig.load(
        tmp_path, mode="live", confirm_live=True, download_budget_bytes=512
    )
    run = workflow.run_data(tmp_path, settings)
    assert stages == [(["feature_wo_messages"], 256), (["messages"], None)]
    summary = source_summary(run).query("source=='stocktwits'")
    assert summary.usable_messages.tolist() == [3, 2]
    assert summary.status.eq("partial").all() and all(
        not span for span in summary.coverage
    )
