# Submit an RDFAnalyzer production from CERN lxplus

Start from an authenticated lxplus session and a complete sealed version-1 production spec.
The YAML below shows the deployment fields to set. Put
`state_root` under your writable EOS allocation when the Condor job area
belongs on EOS. The calling directory, source checkout and original spec
can be on AFS. The controller stages the executable and worker assets under
the EOS job area.

```yaml
backend: htcondor
state_root: /eos/user/a/analyst/production/state
options:
  submission_backend: auto
  output_directory: /eos/user/a/analyst/production/outputs
```

```sh
python -m rdfproduction inspect production.yaml
python -m rdfproduction submit production.yaml
python -m rdfproduction production-status production-locator.json --live
```

`auto` chooses CERN EosSubmit when launched on lxplus or lxlogin with a
resolved EOS state directory. Use `eossubmit` to require it explicitly.
Use `standard` for ordinary Condor submission, such as an AFS job area on
lxplus. A standard CERN submission requires the normal CERN shell
environment. A failed EosSubmit activation or invalid EOS path stops the
submission. The controller loads `lxbatch/eossubmit` in a child process.
CERN describes the facility as experimental.

Create the status locator as described in [Production observability](PRODUCTION_OBSERVABILITY.md#author-a-locator).

The submit command prints the actual schedd, cluster ID and named
`condor_q` command. The resulting `submitted.json` retains the schedd
identity. Live RDFAnalyzer status and recovery use that receipt, including
when the shell has the ordinary CERN environment. A plain `condor_q`
can query a different schedd. If a named query fails because the CERN
environment is missing, use `python -m rdfproduction production-status
production-locator.json --live` on an authenticated CERN login, or run the
printed `condor_q -name ...` command in a child shell with the site module.

Each dataset cluster writes one event log below its `condor_logs` directory.
Stdout, stderr and returned runtime configuration retain per-job filenames.
The launch sets EOS `initialdir` and uses an absolute EOS executable path.
Transferred inputs are regular files, with the shared worker runtime in
one archive. Returned configuration is transferred directly into the log
directory. Large physics products use the existing worker stage-out to
`output_directory` and remain subject to normal storage verification.
Use EOS-compatible files and paths for all Condor-managed transfers.
Controller credentials should come from the site's standard authentication.

CERN's transfer and event log rules are described in the
[CERN Batch guide](https://batchdocs.web.cern.ch/local/eossubmit.html).
