"""Public Actions API paths shared by the CI artifact wait and download."""

import os


def current_run():
    return f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}"


def live_artifacts(api, run):
    page = 1
    while True:
        artifacts = api(f"{run}/artifacts?per_page=100&page={page}")["artifacts"]
        yield from (artifact for artifact in artifacts if not artifact["expired"])
        if len(artifacts) < 100:
            return
        page += 1
