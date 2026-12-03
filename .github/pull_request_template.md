## Summary

<!-- What does this change do, and why? -->

## Related issues

<!-- Link issues with "Fixes #123" or "Refs #123". -->

## Testing

<!-- How was this verified? Include commands and relevant output. -->

- [ ] `make test` passes (Go tests and bats CLI tests)
- [ ] Added or updated end-to-end tests for new filesystem behavior
- [ ] Tested against a live HDFS cluster if the change touches I/O, authentication, or the protocol

## Checklist

- [ ] Change is focused and does not mix unrelated refactors
- [ ] Public API changes are documented in the README and package docs
- [ ] Generated `.pb.go` files were not edited by hand
- [ ] No credentials, tokens, or other sensitive data are included
