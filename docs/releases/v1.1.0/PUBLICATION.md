# Owner publication and branch integration

Run this from the approved Core release worktree, with the
matched CMS worktree at `extensions/cms`. Set the two approved hashes from
the final handoff. See the [qualification receipt](QUALIFICATION.md) for
what each check covers. The commands below are for the owner.

## Verify the release inputs

```bash
set -euo pipefail
core="$PWD"
cms="$core/extensions/cms"
core_commit="${APPROVED_CORE:?set the full approved Core hash from the receipt}"
cms_commit="${APPROVED_CMS:?set the full approved CMS hash from the receipt}"
release=refs/heads/release/v1.1.0
core_tag=v1.1.0
cms_tag=v1.1.0
core_url=https://github.com/brkronheim/RDFAnalyzerCore.git
cms_url=https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS.git
test "$(git -C "$core" remote get-url --push origin)" = git@github.com:brkronheim/RDFAnalyzerCore.git
test "$(git -C "$cms" remote get-url --push origin)" = ssh://git@gitlab.cern.ch:7999/bkronhei/RDFAnalyzerCMS.git
test "$(git -C "$core" rev-parse HEAD)" = "$core_commit"
test "$(git -C "$cms" rev-parse HEAD)" = "$cms_commit"
test -z "$(git -C "$core" status --porcelain)"
test -z "$(git -C "$cms" status --porcelain)"
lock=$(git -C "$core" show "$core_commit:extensions/cms.lock.json")
python3 -c 'import json,sys; lock=json.load(sys.stdin); assert (lock["repository"], lock["revision"], lock["core_api_version"]) == (sys.argv[1], sys.argv[2], 1), lock' "$cms_url" "$cms_commit" <<< "$lock"
git -C "$core" log --oneline v1.0.0.."$core_commit"
git -C "$cms" log --oneline rdfanalyzer-v1.0.0.."$cms_commit"
git -C "$core" diff --stat v1.0.0 "$core_commit"
git -C "$cms" diff --stat rdfanalyzer-v1.0.0 "$cms_commit"

verify_release() {
  local repo=$1 remote=$2 tag=$3 commit=$4 refs tag_ref peeled_ref
  refs=$(git -C "$repo" ls-remote "$remote" "$release" "refs/tags/$tag" "refs/tags/$tag^{}") || return
  test "$(awk -v r="$release" '$2==r {print $1}' <<< "$refs")" = "$commit" || return
  tag_ref=$(awk -v r="refs/tags/$tag" '$2==r {print $1}' <<< "$refs")
  peeled_ref=$(awk -v r="refs/tags/$tag^{}" '$2==r {print $1}' <<< "$refs")
  test "${peeled_ref:-$tag_ref}" = "$commit"
}

publish_release_refs() {
  local repo=$1 tag=$2 commit=$3 title=$4 refs branch_ref tag_ref peeled_ref
  refs=$(git -C "$repo" ls-remote origin "$release" "refs/tags/$tag" "refs/tags/$tag^{}") || return
  branch_ref=$(awk -v r="$release" '$2==r {print $1}' <<< "$refs")
  tag_ref=$(awk -v r="refs/tags/$tag" '$2==r {print $1}' <<< "$refs")
  peeled_ref=$(awk -v r="refs/tags/$tag^{}" '$2==r {print $1}' <<< "$refs")
  if [[ -n $branch_ref && $branch_ref != "$commit" ]] ||
     [[ -n $tag_ref && ${peeled_ref:-$tag_ref} != "$commit" ]]; then
    printf 'Existing remote refs do not match the approved release in %s\n' "$repo" >&2
    return 1
  fi
  if git -C "$repo" show-ref --verify --quiet "refs/tags/$tag"; then
    [[ $(git -C "$repo" rev-parse "refs/tags/$tag^{commit}") == "$commit" ]] || return 1
    if [[ -n $tag_ref && $(git -C "$repo" rev-parse "refs/tags/$tag") != "$tag_ref" ]]; then
      printf 'Local and remote annotated tag objects differ in %s\n' "$repo" >&2
      return 1
    fi
  elif [[ -n $tag_ref ]]; then
    git -C "$repo" fetch origin "refs/tags/$tag:refs/tags/$tag" || return
    [[ $(git -C "$repo" rev-parse "refs/tags/$tag") == "$tag_ref" ]] || return 1
  else
    git -C "$repo" tag -a "$tag" "$commit" -m "$title" || return
  fi
  if [[ -z $branch_ref || -z $tag_ref ]]; then
    git -C "$repo" push --atomic origin "$commit:$release" "refs/tags/$tag" || return
  fi
  verify_release "$repo" origin "$tag" "$commit"
}

verify_integrated() {
  local repo=$1 branch=$2 commit=$3
  git -C "$repo" fetch --no-tags origin "refs/heads/$branch:refs/remotes/origin/$branch" || return
  git -C "$repo" merge-base --is-ancestor "$commit" "refs/remotes/origin/$branch"
}

verify_clone() {
  local remote=$1 tag=$2 commit=$3 path=$4
  if [[ ! -e $path ]]; then
    git clone --branch "$tag" --single-branch "$remote" "$path" || return
  fi
  test "$(git -C "$path" remote get-url origin)" = "$remote" || return
  test "$(git -C "$path" rev-parse HEAD)" = "$commit" || return
  test "$(git -C "$path" cat-file -t "refs/tags/$tag")" = tag || return
  test "$(git -C "$path" rev-parse "refs/tags/$tag^{}")" = "$commit"
}

verify_dir=${VERIFY_DIR:-$(mktemp -d)}
test -d "$verify_dir"
```

Publication can resume with an already approved local or remote annotated
tag. A mismatched ref, a lightweight tag, a rejected atomic push, or a
rejected fetch stops the procedure for owner review. Keep the worktree,
verification directory and approved hashes when resuming. For release
metadata creation, check whether the release entry exists before rerunning
the creation command.

## Publish CMS and verify analyst access

```bash
publish_release_refs "$cms" "$cms_tag" "$cms_commit" 'RDFAnalyzerCMS 1.1.0'
```

Use an ordinary analyst account or a fresh session with the expected
CERN GitLab read credentials to run this check over the lock's HTTPS URL.
Owner SSH access by itself does not verify this installation path.

```bash
verify_release "$cms" "$cms_url" "$cms_tag" "$cms_commit"
verify_clone "$cms_url" "$cms_tag" "$cms_commit" "$verify_dir/cms"
```

Return to the owner session to create the release entry if it is absent.

```bash
glab release create "$cms_tag" --repo "$cms_url" --name 'RDFAnalyzerCMS 1.1.0' \
  --notes-file "$cms/docs/RELEASE_NOTES_v1.1.0.md"
```

Complete and verify the CMS `main` integration using the procedure below
before publishing Core. Keep the lock on the released CMS commit if
integration creates a merge.

## Publish Core and check a clean install

```bash
verify_integrated "$cms" main "$cms_commit"
publish_release_refs "$core" "$core_tag" "$core_commit" 'RDFAnalyzerCore 1.1.0'
verify_release "$core" "$core_url" "$core_tag" "$core_commit"
verify_clone "$core_url" "$core_tag" "$core_commit" "$verify_dir/core"
(
  cd "$verify_dir/core"
  git submodule update --init --recursive -- core/extern
  python3 scripts/fetch_cms.py
  test "$(git -C extensions/cms rev-parse HEAD)" = "$cms_commit"
)
gh release create "$core_tag" --repo brkronheim/RDFAnalyzerCore --verify-tag \
  --title 'RDFAnalyzerCore 1.1.0' --notes-file "$verify_dir/core/docs/releases/v1.1.0/RELEASE_NOTES.md"
```

In the fresh clone follow the [release installation](INSTALLATION.md).
Check native and Python versions and make the credential-free first plot.
Build again with the CMS extension and check the revision and payload
identities in one successful CMS job. Document the verified access and
installation before proceeding to downstream integration.

## Integrate the released commits on fresh branches

Recheck ancestry against the actual live tips before integrating the
release. The commands below handle fast-forward and diverged branches
and preserve intervening remote commits.

```bash
integration_dir=${INTEGRATION_DIR:-$(mktemp -d)}
test -d "$integration_dir"
prepare_integration() {
  local repo=$1 project=$2 branch=$3 commit=$4
  local target="refs/remotes/origin/$branch"
  local work="$integration_dir/$project-$branch"
  git -C "$repo" fetch --no-tags origin "refs/heads/$branch:$target"
  git -C "$repo" rev-list --left-right --count "$target...$commit"
  if [[ -d $work ]]; then
    git -C "$work" status --short
    printf 'Resume the existing review at %s after checking the live target.\n' "$work"
    return
  fi
  git -C "$repo" worktree add -b "review/v1.1.0-$branch" "$work" "$target"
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
verify_integrated "$core" dev "$core_commit"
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

```bash
verify_integrated "$core" main "$core_commit"
```

The [Pages workflow](https://github.com/brkronheim/RDFAnalyzerCore/actions/workflows/jekyll-gh-pages.yml)
builds on `dev` and `main`. Its deploy job runs after a qualifying `main`
event. Publishing the tag alone does not deploy Pages. After `main` is
integrated, check the rendered default-branch README, the deployed
[documentation](https://brkronheim.github.io/RDFAnalyzerCore/), the search
index, and the versioned install and release source links. Confirm that
Pages shows the new release notes and onboarding navigation.
