# faultline

A Raft-replicated key-value store on its own LSM storage engine. A deterministic simulator breaks it on purpose with partitions, crashes, clock skew and disk faults, and a linearizability checker verifies every history.

**Status:** design stage. The design is in [DECISIONS.md](DECISIONS.md), and the code starts next. Each bug the simulator finds will be logged in `BUGS.md` with the seed that reproduces it.
