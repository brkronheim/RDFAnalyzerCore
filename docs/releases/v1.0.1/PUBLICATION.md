# Owner publication and branch integration

Run this from the reviewed Core `prepare-v1.0.1` worktree, with the
matched CMS worktree at `extensions/cms`. Set the two approved hashes from
the final qualification receipt. The commands below are for the owner.

## Verify the release inputs

```bash
set -euo pipefail
core="$PWD"
cms="$core/extensions/cms"
core_commit="${APPROVED_CORE:?set the full approved Core hash from the receipt}"
cms_commit="${APPROVED_CMS:?set the full approved CMS hash from the receipt}"
release=refs/heads/release/v1.0.1
core_tag=v1.0.1
cms_tag=rdfanalyzer-v1.0.1
core_url=https://github.com/brkronheim/RDFAnalyzerCore.git
cms_url=https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS.git
test "$(git -C "$core" remote get-url --push origin)" = git@github.com:brkronheim/RDFAnalyzerCore.git
test "$(git -C "$cms" remote get-url --push origin)" = ssh://git@gitlab.cern.ch:7999/bkronhei/RDFAnalyzerCMS.git
test "$(git -C "$core" rev-parse refs/heads/prepare-v1.0.1)" = "$core_commit"
test "$(git -C "$cms" rev-parse refs/heads/prepare-v1.0.1)" = "$cms_commit"
test -z "$(git -C "$core" status --porcelain)"
test -z "$(git -C "$cms" status --porcelain)"
lock=$(git -C "$core" show "$core_commit:extensions/cms.lock.json")
python3 -c 'import json,sys; lock=json.load(sys.stdin); assert (lock["repository"], lock["revision"], lock["core_api_version"]) == (sys.argv[1], sys.argv[2], 1), lock' "$cms_url" "$cms_commit" <<< "$lock"
git -C "$core" log --oneline v1.0.0.."$core_commit"
git -C "$cms" log --oneline rdfanalyzer-v1.0.0.."$cms_commit"
git -C "$core" diff --stat v1.0.0 "$core_commit"
git -C "$cms" diff --stat rdfanalyzer-v1.0.0 "$cms_commit"

require_new_refs() {
  local repo=$1 tag=$2 refs
  refs=$(git -C "$repo" ls-remote origin "$release" "refs/tags/$tag" "refs/tags/$tag^{}")
  test -z "$refs"
  if git -C "$repo" show-ref --verify --quiet "refs/tags/$tag"; then
    printf 'Local release tag already exists in %s: %s\n' "$repo" "$tag" >&2
    return 1
  fi
}

verify_release() {
  local repo=$1 remote=$2 tag=$3 commit=$4 refs
  refs=$(git -C "$repo" ls-remote "$remote" "$release" "refs/tags/$tag" "refs/tags/$tag^{}")
  test "$(awk -v r="$release" '$2==r {print $1}' <<< "$refs")" = "$commit"
  test "$(awk -v r="refs/tags/$tag^{}" '$2==r {print $1}' <<< "$refs")" = "$commit"
}

require_new_refs "$cms" "$cms_tag"
require_new_refs "$core" "$core_tag"
```

If a branch or tag already exists, stop and inspect both exact targets
before resuming from the corresponding verification step. Preserve an
existing tag. If the server rejects atomic pushes, stop and review the
server capabilities and publication state.

## Publish CMS and verify analyst access

```bash
git -C "$cms" tag -a "$cms_tag" "$cms_commit" -m 'RDFAnalyzerCMS 1.0.1'
git -C "$cms" push --atomic origin "$cms_commit:$release" "refs/tags/$cms_tag"
verify_release "$cms" origin "$cms_tag" "$cms_commit"

verify_dir=$(mktemp -d)
```

Use an ordinary analyst account or a fresh session with the expected
CERN GitLab read credentials to run this check over the lock's HTTPS URL.
Owner SSH access by itself does not verify this installation path.

```bash
verify_release "$cms" "$cms_url" "$cms_tag" "$cms_commit"
git clone --branch "$cms_tag" --single-branch "$cms_url" "$verify_dir/cms"
test "$(git -C "$verify_dir/cms" rev-parse HEAD)" = "$cms_commit"
test "$(git -C "$verify_dir/cms" cat-file -t "refs/tags/$cms_tag")" = tag
glab release create "$cms_tag" --repo "$cms_url" --name 'RDFAnalyzerCMS 1.0.1' \
  --notes-file "$verify_dir/cms/docs/RELEASE_NOTES_v1.0.1.md"
```

Prepare the CMS `main` integration using the procedure below. Keep the
Core lock on the released CMS commit even if integration creates a merge.

## Publish Core and check a clean install

```bash
require_new_refs "$core" "$core_tag"
git -C "$core" tag -a "$core_tag" "$core_commit" -m 'RDFAnalyzerCore 1.0.1'
git -C "$core" push --atomic origin "$core_commit:$release" "refs/tags/$core_tag"
verify_release "$core" "$core_url" "$core_tag" "$core_commit"
git clone --branch "$core_tag" "$core_url" "$verify_dir/core"
test "$(git -C "$verify_dir/core" rev-parse HEAD)" = "$core_commit"
test "$(git -C "$verify_dir/core" cat-file -t "refs/tags/$core_tag")" = tag
(
  cd "$verify_dir/core"
  git submodule update --init --recursive -- core/extern
  python3 scripts/fetch_cms.py
  test "$(git -C extensions/cms rev-parse HEAD)" = "$cms_commit"
)
gh release create "$core_tag" --repo brkronheim/RDFAnalyzerCore --verify-tag \
  --title 'RDFAnalyzerCore 1.0.1' --notes-file "$verify_dir/core/docs/releases/v1.0.1/RELEASE_NOTES.md"
```

In the fresh clone follow the [release installation](INSTALLATION.md).
Check native and Python versions and make the credential-free first plot.
Build again with the CMS extension and check the revision and payload
identities in one successful CMS job. Document the verified access and
installation before proceeding to downstream integration.

## Integrate the released commits on fresh branches

Recheck ancestry against the actual live tips. The observed Core `dev`
tip was an ancestor of the candidate. Core `main` had diverged. CERN
GitLab live refs need authenticated access. Its cached `origin/main`
was an ancestor of the CMS candidate. The commands below handle either
case and preserve intervening remote commits.

```bash
integration_dir=$(mktemp -d)
prepare_integration() {
  local repo=$1 project=$2 branch=$3 commit=$4
  local target="refs/remotes/origin/$branch"
  local work="$integration_dir/$project-$branch"
  git -C "$repo" fetch --no-tags origin "refs/heads/$branch:$target"
  git -C "$repo" rev-list --left-right --count "$target...$commit"
  git -C "$repo" worktree add -b "review/v1.0.1-$branch" "$work" "$target"
  if git -C "$work" merge-base --is-ancestor "$target" "$commit" ||
     git -C "$work" merge-base --is-ancestor "$commit" "$target"; then
    git -C "$work" merge --ff-only "$commit"
  else
    git -C "$work" merge --no-ff --no-commit "$commit"
    git -C "$work" diff --cached --stat
    printf 'Review the staged merge and commit it in %s after validation.\n' "$work"
  fi
}
```

Run each step separately in this order. Review the merge and resolve any
conflicts in its isolated worktree. Commit a pending merge after review.

```bash
# Run after CMS publication and HTTPS access verification.
prepare_integration "$cms" cms main "$cms_commit"
# After CMS main is reviewed and integrated, and Core publication is verified:
prepare_integration "$core" core dev "$core_commit"
# After Core dev is integrated and its checks pass:
prepare_integration "$core" core main "$core_commit"
```

Use the qualified release commit for Core `main` so unrelated `dev` changes
need their own review. Before integrating each branch, run the relevant
checkout build, focused calibration and inference tests, and first-plot
checks. For Core `main`, also run the documentation checks. Preserve the
qualifying candidate as an ancestor. A review merge may have a different
hash from the release. Keep both release tags on their approved hashes.

Where direct pushes are allowed, use the following owner command after
review. Repeat with `project=cms branch=main approved=$cms_commit`, then
`project=core branch=dev approved=$core_commit`, then
`project=core branch=main approved=$core_commit`. For protected branches,
use the repository's normal reviewed merge mechanism and retain ancestry
to the approved commit. Recheck after any remote update.

```bash
work="$integration_dir/$project-$branch"
test -z "$(git -C "$work" status --porcelain)"
git -C "$work" merge-base --is-ancestor "$approved" HEAD
git -C "$work" push origin "HEAD:refs/heads/$branch"
test "$(git -C "$work" ls-remote origin "refs/heads/$branch" | awk '{print $1}')" = \
  "$(git -C "$work" rev-parse HEAD)"
```

## Verify the landing page and GitHub Pages

The [Pages workflow](https://github.com/brkronheim/RDFAnalyzerCore/actions/workflows/jekyll-gh-pages.yml)
builds on `dev` and `main`. Its deploy job runs after a qualifying `main`
event. Publishing the tag alone does not deploy Pages. After `main` is
integrated, check the rendered default-branch README, the deployed
[documentation](https://brkronheim.github.io/RDFAnalyzerCore/), the search
index, and the versioned install and release source links. Confirm that
Pages shows the new release notes and onboarding navigation.
