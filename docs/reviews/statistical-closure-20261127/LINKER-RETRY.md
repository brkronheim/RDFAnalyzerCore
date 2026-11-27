# lxplus999 linker preflight correction

The initial remote attempt on lxplus999 stopped before physics on image anchor `usr/bin/ld`. Its reported failure archive digest is `86645ce9313f929961d716f592760d360bcdb99e26381037bcf23662f580feaf`. System Python 3.9 ran the bootstrap successfully.

The pinned EL9 image defines `/usr/bin/ld -> /etc/alternatives/ld -> /usr/bin/ld.bfd`. Opening `image / "usr/bin/ld"` from the host followed an absolute link into host alternatives. On the publishing host, both linkers have SHA-256 `f770413685aed2ffcbf85c229327e12815810bfb6a4a7c80e6e3df0c43b34de5`. Substituting a different host linker in a private mount namespace reproduced the original error, while the corrected verifier verified the image and all five package trees in the same namespace.

Core commit `d1cfab229a14cf61b63bd31fe37a00392bef827a` anchors path resolution at the immutable image root, respects image directory links, limits symlink traversal and reports expected/observed bytes on mismatch. Five regression tests cover an alternatives chain, directory links, parent traversal, missing targets, cycles and invalid anchors. The repaired release changes two sealed file records, `environment/verify.py` and `source.json`. The runtime hashes, the 66 inputs, all statistical references and the model identity are unchanged. The original sealed package remains valid historical evidence of the first attempt.

- Corrected release: `34fd11951947afc9582d99f12844230639a6ec703b3dc3d21ddeb4289dcafd89`
- Model: `8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1`
- Local results and test logs: `/home/bkronhei/rdf-campaign-releases/multisite-20261127/linker-fix`
- Retry transfer: `rdf-vjets-lxplus-retry.tar.gz`, 16,236 bytes, SHA-256 `817eb340381058c595c24e25548245bf68879be235f39d2c13fd45a666083876`

### Copy from the source machine

```bash
F=/home/bkronhei/rdf-campaign-releases/multisite-20261127/linker-fix
ssh bkronhei@lxplus.cern.ch 'mkdir -p "$HOME/rdf-vjets-site-20261127"' &&
scp "$F/rdf-vjets-lxplus-retry.tar.gz" bkronhei@lxplus.cern.ch:rdf-vjets-site-20261127/
```

### Retry from the existing lxplus999 shell

```bash
(
set -euo pipefail
cd "$HOME/rdf-vjets-site-20261127"
echo '817eb340381058c595c24e25548245bf68879be235f39d2c13fd45a666083876  rdf-vjets-lxplus-retry.tar.gz' | sha256sum -c -
kit=$(mktemp -d)
tar xzf rdf-vjets-lxplus-retry.tar.gz -C "$kit"
bash "$kit/retry-linker.sh"
)
```

The script copies the earlier failure receipt to persistent storage if its bytes still match the reported digest. It uses a fresh working directory, reuses the user's existing extracted bundle or the original archive in the transfer directory, applies the verified delta to the copy, verifies the new release and runs both modes. Expected success is `modes=replay,rebuild physics_comparison=PASS` and `SECOND_SITE_RESTORED`. The compact return also records preflight failures. The corrected release still needs a CERN run.

### Return and verify from the source machine

```bash
(
set -euo pipefail
F=/home/bkronhei/rdf-campaign-releases/multisite-20261127/linker-fix
mkdir -p "$F/returned"
cd "$F/returned"
remote=bkronhei@lxplus.cern.ch:rdf-vjets-site-20261127
scp "$remote/lxplus-linker-results.tar.gz" "$remote/lxplus-linker-results.tar.gz.sha256" .
sha256sum -c lxplus-linker-results.tar.gz.sha256
/usr/bin/python3 -I "$F/transfer/rdf-vjets-lxplus/site_test.py" verify-results \
  --site lxplus --expect 34fd11951947afc9582d99f12844230639a6ec703b3dc3d21ddeb4289dcafd89 \
  --results "$PWD/lxplus-linker-results.tar.gz" --scratch "$F/local"
)
```
