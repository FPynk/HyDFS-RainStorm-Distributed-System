# Docker quick start

The Compose setup in this folder lets you spin up the mp4 node inside a disposable
container without having to install Go locally. Everything below assumes you are
running the commands **from the directory that contains `cs425-g88-mp4/`** (one
level above the project itself).

## Windows quick notes (WSL + PowerShell)

- **WSL** – Launch your Linux shell, `cd` to the Windows path
  (e.g., `cd "/mnt/c/Users/Andrew/Desktop/UIUC College Work/Fall 25/CS 425"`),
  then run the commands in the next section verbatim.
- **PowerShell** – Use Windows paths and PowerShell-style environment overrides:

  ```powershell
  # From the folder that contains cs425-g88-mp4 (one level up from the project)
  Set-Location 'C:\Users\Andrew\Desktop\UIUC College Work\Fall 25\CS 425'

  # Build + run with custom Go version / port overrides
  $env:GO_VERSION = "1.25"
  $env:MP4_TCP_PORT = "18889"
  $env:MP4_UDP_PORT = "18888"
  docker compose -f .\cs425-g88-mp4\docker\docker-compose.yaml up --build

  # Clear overrides when done (optional)
  Remove-Item Env:GO_VERSION, Env:MP4_TCP_PORT, Env:MP4_UDP_PORT -ErrorAction Ignore
  ```

  Replace the `Set-Location` path with wherever the repo lives on your machine.

## Prerequisites

- Docker Engine 24+ with the Docker Compose plugin (`docker compose` command)
- (Optional) Ability to expose UDP 8888 and TCP 8889 on your host

## Key commands

```bash
# 1. Build the image and start the node
GO_VERSION=1.25 docker compose -f cs425-g88-mp4/docker/docker-compose.yaml up --build

# 2. Launch an interactive shell attached to the node's CLI
GO_VERSION=1.25 docker compose -f cs425-g88-mp4/docker/docker-compose.yaml run --rm mp4-node

# 3. View logs while the service is running
docker compose -f cs425-g88-mp4/docker/docker-compose.yaml logs -f

# 4. Stop everything and clean up containers/networks
docker compose -f cs425-g88-mp4/docker/docker-compose.yaml down --remove-orphans

# 5. Force a clean rebuild of the Go binary
GO_VERSION=1.25 docker compose -f cs425-g88-mp4/docker/docker-compose.yaml build --no-cache
```

Notes:
- Replace `GO_VERSION=1.22` with any published Go tag (for example `1.23` or
  `1.25`) when newer toolchains become available. The default is `1.22` if the
  variable is omitted.
- `mp4-node` exposes UDP 8888 and TCP 8889 by default. Override these with the
  `MP4_UDP_PORT` and `MP4_TCP_PORT` environment variables when invoking
  `docker compose` (e.g., `MP4_TCP_PORT=18000 ... up`).
- The repository root is bind-mounted into the container at `/workspace`, so the
  CLI commands that read local files (e.g., `create`, `append`) can operate on
  whatever you have inside the project folder on the host.

## File map

- `docker-compose.yaml` – orchestrates the development container (bind mount,
  ports, env vars)
- `Dockerfile` – multi-stage build that compiles the Go binary and produces a
  slim runtime image

Feel free to adjust the Compose file or extend it with additional services if
you need to emulate multiple HyDFS nodes.
