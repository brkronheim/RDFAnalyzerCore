# Discover qualified statistical models

A directory can contain a `model-package.json` index with the schema
`rdf-statistical-model-package-v1`. Each role points to an existing relative
artifact and its SHA-256. The model name and backend records describe the
package's scientific scope. The analysis owns their interpretation, including
which receipt establishes qualification and which model definitions are
available. The package identity covers the index and ignores JSON formatting
and the containing directory name.

A trusted release or handoff must supply the expected package ID separately.

```sh
python -m statistical_inference.model_package MODEL_DIR --expect EXPECTED_ID
python -m statistical_inference.model_package MODEL_DIR --expect EXPECTED_ID --verify fit_receipt
```

Metadata lookup does not open the indexed files. For use, open only the
selected role through `ModelPackage.open(role)`. Read it within the context
manager. It yields a seekable file object over the same descriptor that was
checked and rejects changes detected during access. A package verifies
artifact identity. Its supplied scientific qualification and backend claims
come from each model's own evidence.

Build and fit receipts retain their existing formats. Packages can list an
analysis workflow as the contract where the scientific model is executable
code. Backend-specific diagnostics remain in the corresponding result. Do
not copy a bank just to list it when a qualified input inventory already
identifies the archived banks.
