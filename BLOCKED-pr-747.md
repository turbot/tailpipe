## Kind: design

# PR #747: `shipyard/changelog-line` cannot be cleared from this PR without a product call

**The feedback.** The only outstanding item is the red check `shipyard/changelog-line`: "The PR body has no `Changelog:` line". There is no review verdict, no thread and no comment. The `pr / pr` check is red for the same reason.

**Why it is stuck.** The PR adds only `.epics/745-.../epic.md` and `README.md`. `.epics/` is not in `notShipped` in `.github/shipyard.yml`, so Shipyard counts these files as shipped and wants a `Changelog:` line. Shipyard reads `notShipped` from the base branch's config, never the PR head (`turbot/shipyard-workflows` `changelog-line.yml` checks out `pull_request.base.sha`: "a PR cannot edit the terms it is checked against"). So adding `.epics/` to `notShipped` on this branch (I tried, then dropped it) cannot turn the check green. There is no opt-out line.

**Options.**
1. Land `- .epics/` under `notShipped` in `.github/shipyard.yml` on `develop` in its own PR, then re-run the check here. Every future epic brief PR in this repo needs it too. A feedback run may not branch off the base, so I did not open it.
2. Add a `Changelog:` line to this PR's body. It would be published in the release notes for a brief that changes nothing a user can run, so I did not guess at wording.

**Recommendation.** Option 1, then re-run `shipyard/changelog-line` on this PR. Nothing else is owed here (`fleet gates owed`: docs only, nothing owed).
