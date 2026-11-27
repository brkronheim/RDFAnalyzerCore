"""Main module of the transferred qualification worker zipapp."""
import sys
from control_fixture import moments
from partition_artifact import artifact_bytes

aid, pid, sample, file_id, first, end, inject = sys.argv[1:]
if inject == "1":
    sys.exit(42)
first, end = int(first), int(end)
sys.stdout.buffer.write(artifact_bytes(pid, sample, file_id, first, end, *moments(first, end), attempt_id=aid))
