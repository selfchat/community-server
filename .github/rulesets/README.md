# Branch and tag rules

GitHub's free plan has no branch or tag rules for private repositories.
Once this repository is public, apply these once:

```sh
gh api -X POST repos/OWNER/REPO/rulesets --input .github/rulesets/main.json
gh api -X POST repos/OWNER/REPO/rulesets --input .github/rulesets/tags.json
```

- **main**: can't be deleted or force-pushed; history stays linear; changes
  come through a pull request, merged by squashing, with review threads
  resolved. Admins can bypass, so the release workflow can push its
  version bump.
- **tags**: release tags (`v*`) can't be deleted, moved or force-pushed.

Add required status checks (CI) to `main.json` once the checks run on
GitHub's runners for every pull request.
