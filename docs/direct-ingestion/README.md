# Plugin mode and trace_api mode

You find the operator documentation for both modes at [roborovski.io](https://roborovski.io/guides/choosing-a-setup/). In plugin mode, nodeos writes core storage through `eosio::roborovski_writer_plugin`. In trace_api mode, coreindex converts the trace files nodeos writes.

| Task | Page |
| --- | --- |
| Build and run nodeos with the plugin | [Setting Up nodeos](https://roborovski.io/guides/nodeos/) |
| Replay a block log into a new store | [Replaying a Block Log](https://roborovski.io/guides/replay/) |
| Run coreindex with `--read-only` | [Setting Up coreindex](https://roborovski.io/guides/coreindex/) |
| Set up trace_api mode | [Setting Up trace_api Mode](https://roborovski.io/advanced/trace-api-mode/) |
| Check a store before you change modes | [Running a Preflight](https://roborovski.io/advanced/preflight/) |
| Change modes | [Moving a Store Between Modes](https://roborovski.io/advanced/cutover/) |
| Move several servers to plugin mode | [Rolling Out Plugin Mode](https://roborovski.io/advanced/rollout/) |
| Recover a store after a crash | [Recovering a Store](https://roborovski.io/operations/recover/) |
| Rebuild damaged history or the ABI cache | [Repairing a Store](https://roborovski.io/operations/repair/) |
