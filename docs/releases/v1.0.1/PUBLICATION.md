# Owner publication handoff

Run these steps in the reviewed Core `prepare-v1.0.1` worktree with its CMS
release worktree at `extensions/cms`. Publication requires owner approval
and authenticated GitHub and CERN GitLab clients. The local preparation
leaves the tags and remotes untouched.

## Review and approve exact sources

```bash
set -e
core="$PWD"
cms="$core/extensions/cms"
core_commit=$(git -C "$core" rev-parse prepare-v1.0.1)
cms_commit=$(git -C "$cms" rev-parse prepare-v1.0.1)
git -C "$core" diff --stat v1.0.0 "$core_commit"
git -C "$cms" diff --stat rdfanalyzer-v1.0.0 "$cms_commit"
git -C "$core" log --oneline v1.0.0.."$core_commit"
git -C "$cms" log --oneline rdfanalyzer-v1.0.0.."$cms_commit"
locked=$(git -C "$core" show "$core_commit:extensions/cms.lock.json" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["revision"])')
test "$locked" = "$cms_commit"
```

Review the qualification receipts and the list of approval items. Use the
current remote refs for publication decisions. Local Core `main` and cached
`origin/main` are at different histories, and the cached Core remote main
diverges from this candidate. Core v1.0.0 used a `release/v1.0.0` branch
before integration. Keep the candidate on its own release branch so the
exact qualified commit can be tagged. Later downstream integration can go
through the reviewed branch workflow. The commands below create coordinated
`release/v1.0.1` refs, without rewriting either main or dev. If the owner
selects another publication branch, compare ancestry to its live tip and
use a reviewed non-forced fast-forward where possible. Requalify any
different commit intended for the tag.

## Publish CMS and verify access

The previous CMS tag was `rdfanalyzer-v1.0.0`; retain the namespace for
its 1.0.1 tag. Use the checked CERN GitLab `origin`.

```bash
git -C "$cms" tag -a rdfanalyzer-v1.0.1 "$cms_commit" -m "RDFAnalyzerCMS 1.0.1"
git -C "$cms" push origin "$cms_commit:refs/heads/release/v1.0.1" refs/tags/rdfanalyzer-v1.0.1
test "$(git -C "$cms" ls-remote origin 'refs/tags/rdfanalyzer-v1.0.1^{}' |
  awk '{print $1}')" = "$locked"
glab release create rdfanalyzer-v1.0.1   --repo https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS   --name "RDFAnalyzerCMS 1.0.1" --notes-file "$cms/docs/RELEASE_NOTES_v1.0.1.md"
```

Verify access with the actual release lock URL and a fresh clone using
the same permissions expected of users. A successful SSH push alone
does not establish HTTPS read access for the analyst.

```bash
cms_url=$(git -C "$core" show "$core_commit:extensions/cms.lock.json" |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["repository"])')
verify_dir=$(mktemp -d)
git clone --branch rdfanalyzer-v1.0.1 --single-branch "$cms_url" "$verify_dir/cms"
test "$(git -C "$verify_dir/cms" rev-parse HEAD)" = "$locked"
```

[GitLab release CLI](https://docs.gitlab.com/cli/release/create/).

## Publish Core and verify installation

```bash
git -C "$core" tag -a v1.0.1 "$core_commit" -m "RDFAnalyzerCore 1.0.1"
git -C "$core" push origin "$core_commit:refs/heads/release/v1.0.1" refs/tags/v1.0.1
test "$(git -C "$core" ls-remote origin 'refs/tags/v1.0.1^{}' |
  awk '{print $1}')" = "$core_commit"
gh release create v1.0.1 --repo brkronheim/RDFAnalyzerCore --verify-tag   --title "RDFAnalyzerCore 1.0.1"   --notes-file "$core/docs/releases/v1.0.1/RELEASE_NOTES.md"

git clone --branch v1.0.1 https://github.com/brkronheim/RDFAnalyzerCore.git "$verify_dir/core"
git -C "$verify_dir/core" submodule update --init --recursive -- core/extern
(
  cd "$verify_dir/core"
  python3 scripts/fetch_cms.py
  test "$(git -C extensions/cms rev-parse HEAD)" = "$locked"
)
```

From the fresh clone follow the [release installation](INSTALLATION.md),
check the native and Python versions and run the credential-free first plot.
Verify the CMS build and its provenance in a separate run with the reviewed
payload access. [GitHub release CLI](https://cli.github.com/manual/gh_release_create).
