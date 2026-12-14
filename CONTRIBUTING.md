# Contributing to QuorumDB

Thank you for your interest in contributing to QuorumDB!

## Development Workflow

1. Fork and clone the repository.
2. Ensure Go 1.23+ is installed.
3. Run the test suite before making changes:
   ```bash
   go test -race ./...
   ```
4. Make your changes with clear, focused commits and unit/integration tests.
5. Verify formatting and static checks:
   ```bash
   gofmt -w .
   go vet ./...
   go test -race -cover ./...
   ```
6. Open a pull request describing the motivation, architectural impact, and test coverage.
