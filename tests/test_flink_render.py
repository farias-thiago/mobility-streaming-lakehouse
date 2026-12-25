"""What goes to the SQL client: filled placeholders, and no comments (a resume hung in the client's splitter)."""

from mobility_lakehouse import flink


def test_render_fills_every_placeholder_and_strips_comments(monkeypatch):
    monkeypatch.setattr(flink, "_env", lambda name: "secret-for-test")
    for job, pipeline, secrets in (("10_ingest", "ingest-trip-events", 0), ("20_score", "score-zone-demand", 1)):
        text = flink.render(job)
        assert "{{" not in text
        assert not any(line.lstrip().startswith("--") for line in text.splitlines())
        assert text.count("secret-for-test") == secrets  # only in the JDBC table options of the scoring job
        assert flink.pipeline_name(text) == pipeline
