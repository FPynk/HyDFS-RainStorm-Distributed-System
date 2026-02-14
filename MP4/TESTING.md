# Test Instructions

How to run the tests in this repo (all commands from the repo root):

- Prereq: Go 1.25+ installed and on `PATH`. In containers where `/root/.cache` is read-only, point `GOCACHE` at a local dir, e.g. `GOCACHE=$(pwd)/.cache`.

- FileOps tests only (avoids incomplete Leader code):
  ```bash
  GOCACHE=$(pwd)/.cache go test -v main.go FileOps.go Message.go Presence.go Utility.go PostOffice.go fileops_test.go
  

- Leader unit tests:
  ```bash
  GOCACHE=$(pwd)/.cache go test -v leader_test.go Leader.go main.go Message.go Utility.go PostOffice.go
  ```

- Mother unit tests:
  ```bash
  GOCACHE=$(pwd)/.cache go test -v main.go FileOps.go Message.go Presence.go Utility.go PostOffice.go Mother.go mother_test.go
  ```

- TaskProcess unit tests (guarded by the `taskprocess` build tag):
  ```bash
  GOCACHE=$(pwd)/.cache go test -v -tags taskprocess TaskProcess.go taskprocess_test.go
  ```
  You can target just that test file if you prefer:
  ```bash
  GOCACHE=$(pwd)/.cache go test -v -tags taskprocess ./taskprocess_test.go
  ```

- Mother + TaskProcess integration tests (guarded by the `integration` tag; builds taskprocess binary):
  ```bash
  GOCACHE=$(pwd)/.cache go test -v -tags integration Mother.go mother_taskprocess_integration_test.go TaskProcess.go Message.go Utility.go PostOffice.go
  ```

- Leader + Mother + TaskProcess integration tests
  ```bash
  GOCACHE=$(pwd)/.cache go test -v -tags integration_leader \
  Mother.go Leader.go Message.go Utility.go PostOffice.go FileOps.go TaskProcess.go leader_integration_test.go
  ```
- Run everything in the module (will fail unless Leader and other stubs compile):
  ```bash
  GOCACHE=$(pwd)/.cache go test -v ./...
  ```

All tests are in `package main` and use only the standard library; they rely on in-memory channels and temp dirs, so no real network I/O is needed.
