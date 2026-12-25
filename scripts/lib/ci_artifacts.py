"""Public Actions API paths shared by the CI artifact wait and download."""

import os


def current_run(run_id=None):
    """The API path of this Actions run, or of the run `run_id` in the same repository."""
    run_id = run_id or os.environ["GITHUB_RUN_ID"]
    return f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{run_id}"


def live_artifacts(api, run):
    page = 1
    while True:
        artifacts = api(f"{run}/artifacts?per_page=100&page={page}")["artifacts"]
        yield from (artifact for artifact in artifacts if not artifact["expired"])
        if len(artifacts) < 100:
            return
        page += 1
