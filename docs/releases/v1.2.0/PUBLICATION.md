# Publication after approval

Use the approved Core hash from the exact-release qualification receipt. Review Core-only readiness separately from the coordinated CMS gate. The public repository already has releases for v1.0.0 and v1.1.0. Publish the cumulative v1.2.0 notes as the next release.

The following commands are for the approved publication, from the tested local release checkout. Check the remote branch and tag before creating refs and stop if an existing ref disagrees with the approved commit.

```bash
set -euo pipefail
approved_core="${APPROVED_CORE:?Set the reviewed full release commit}"
public_repo=https://github.com/brkronheim/RDFAnalyzerCore.git
release_branch=refs/heads/release/v1.2.0
test "$(git rev-parse HEAD)" = "$approved_core"
test -z "$(git status --porcelain)"
git merge-base --is-ancestor v1.1.0 "$approved_core"
git diff --check v1.1.0 "$approved_core" -- . ':(exclude)docs/performance/*.patch'
git submodule status --recursive
test -z "$(git ls-remote "$public_repo" "$release_branch" refs/tags/v1.2.0)"
git tag -a v1.2.0 "$approved_core" -m "RDFAnalyzerCore v1.2.0"
git push --atomic "$public_repo" "$approved_core:$release_branch" refs/tags/v1.2.0
test "$(git ls-remote "$public_repo" 'refs/tags/v1.2.0^{}' | cut -f1)" = "$approved_core"
gh release create v1.2.0 --repo brkronheim/RDFAnalyzerCore --verify-tag \
  --title "RDFAnalyzerCore v1.2.0" --notes-file docs/releases/v1.2.0/RELEASE_NOTES.md
```

Use ordinary authenticated GitHub access. Verify the tag and release URLs and perform the recursive public checkout once the tag is visible. If shipping a binary SDK, attach only the reviewed relocation bundle and its checksums. Compiler, ROOT, SOABI and external loader requirements remain part of the bundle's deployment contract. Keep raw infrastructure and campaign receipts with the producing projects. Add immutable benchmark links after `brkronheim/RDFAnalyzerAGC` and `brkronheim/RDFAnalyzerCMSIntegrationChallenge` and the referenced evidence are publicly accessible.
