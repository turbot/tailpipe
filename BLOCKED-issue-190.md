# BLOCKED: issue #190

## Kind: environment

## What I was doing
Maintainer decision A: fix unknown config fields in `turbot/tailpipe-plugin-sdk` (`ParseConfigIntoTarget`), then pick it up in tailpipe when plugins rebuild against that SDK.

## Done
- Wrote and tested the SDK change in a scratch clone (`$TMPDIR/sdk`, branch `fix/unknown-config-fields`, commit 5e4b711 on `develop` b06189f). `ParseConfigIntoTarget` returns an error naming each attribute or block that no config struct (target or nested) has, with its file range; sources, connections and formats all use it. New tests in `parse/parse_test.go` fail without the change and pass with it; `go test ./...` passes.
- The full patch is posted on the issue: https://github.com/turbot/tailpipe/issues/190#issuecomment-7582316055

## Ruled out
- Pushing the SDK branch: the run's token covers `turbot/tailpipe` only; `git push` to `turbot/tailpipe-plugin-sdk` returned 403.
- A tailpipe-side change or test now: the error comes from the plugin, so it cannot be proven until an SDK release exists and a plugin is built against it. No faked proof.

## Needed
SDK PR: apply the patch from the issue comment to `turbot/tailpipe-plugin-sdk` and open a PR into `develop` (with a `Changelog:` line).

## Next steps
1. A person opens and merges the SDK PR and releases the SDK.
2. Rebuild plugins (core first) against it; bump `github.com/turbot/tailpipe-plugin-sdk` in tailpipe's `go.mod`.
3. A later run adds the tailpipe test that a plugin's config error reaches `tailpipe collect` before collection, opens the PR with `Closes #190`.
