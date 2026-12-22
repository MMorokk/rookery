# Held-out quality fixtures

Scenarios for the quality baseline and the optimization release gate
(spec §8.2, plan Task 11). `rookery_server::efficiency::quality` plays each
file through the daemon's governor, criteria ledger and check evaluator and
grades the outcome against its `[expect]` section, which the scenario never
sees. Keep evaluation answers out of anything an agent can read.
