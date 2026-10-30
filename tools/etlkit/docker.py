"""Helpers for the local Astro compose stack's containers."""

import subprocess

import typer


def compose_container(service: str) -> str:
    """Resolve a running container by its Compose service label.

    Astro appends a hash to the Compose project, so container names aren't stable —
    the service label is. Mirrors the `_cid` recipe in the Justfile.
    """
    result = subprocess.run(
        ["docker", "ps", "-qf", f"label=com.docker.compose.service={service}", "-f", "name=delphi-etl"],
        capture_output=True,
        text=True,
    )
    containers = result.stdout.split()
    if result.returncode != 0 or not containers:
        typer.echo(
            f"Could not find a running '{service}' container "
            f"(label com.docker.compose.service={service}, name match 'delphi-etl').\n"
            "Is the local Astro stack running? See the Justfile for start commands.",
            err=True,
        )
        raise typer.Exit(1)
    return containers[0]


def docker_exec(service: str, *cmd: str) -> subprocess.CompletedProcess:
    """Run CMD in SERVICE's container and return the result without checking its exit code."""
    return subprocess.run(["docker", "exec", compose_container(service), *cmd], capture_output=True, text=True)
