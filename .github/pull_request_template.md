## Change
Describe the behavior or feature and why it is needed.

## Verification
- [ ] Unit tests pass
- [ ] CI package builds pass
- [ ] Download the matching platform artifact from Actions
- [ ] Launch the portable build or install the package
- [ ] Connect to a disposable Kafka lab and verify the affected behavior
- [ ] Confirm two or more independent app instances can be opened

## Notes for reviewer
List known limitations or manual checks. Maintainer reviews, tests and merges.

## Architecture / quality gates for affected areas
- [ ] UI changes: keyboard, focus, resize and DPI considered; Windows/macOS behavior verified or clearly marked unverified
- [ ] Threading changes: no Qt widget access from workers, bounded operations, cancellation and error handling
- [ ] Security: TLS validation and least privilege; no secrets or event payloads in logs/config/commits
- [ ] Packaging: exact portable and installer artifacts tested, checksums, icon and independent instances verified
- [ ] Verify Qt bundled dependencies, notices, corresponding sources and LGPL replacement/rebuild instructions
- [ ] Document remaining limitations; maintainers retain merge/release control
