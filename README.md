# Lagrange: crash-safe, exactly-once execution for multi-agent workflows
Every tool call takes effect exactly once, and a failed workflow undoes itself in the right order, automatically.
Proof of concept:
 
AI agents that take real actions (reserving budget, emailing vendors) fail halfway: retries send duplicates, failed runs leave systems half-done, and crashes lose progress. Lagrange makes every tool declare its algebra (idempotent, invertible, or irreversible) and derives retries, rollback order and approval gates from it.
 
## Run it
 
```
java Lagrange.java
```
 
Requires JDK 17 or newer, with no build step. The seed is fixed, so the output matches `output.txt`.
 
## What it shows
 
The same RFP workflow (reserve budget, open a procurement case, draft with a model call, email 40 vendors behind one approval) runs 1,000 times with injected faults: lost replies, worker crashes and legal rejections.
 
| Over 1,000 runs | Naive retry | Lagrange |
| --- | --- | --- |
| Duplicate vendor emails | 3,955 | 0 |
| Runs needing manual cleanup | 260 | 0 |
| Leaked budget reservations | 240 | 0 |
| Rejected runs rolled back cleanly | 0 of 79 | 79 of 79 |
 
Mechanisms used: stable idempotency keys (one per step), a write-ahead journal replayed after a crash, compensation in reverse commit order ((ab)^-1 = b^-1 a^-1), sandbox checks of each tool's declared contracts, and a compile-time approval gate for irreversible actions.
 
Change the fault rates at the top of the file to experiment.
 
Built with an AI coding assistant. The full design brief in "Lagrange Crash-Safe, Exactly-Once Execution for Multi-Agent Workflows (Final).pdf"
 
