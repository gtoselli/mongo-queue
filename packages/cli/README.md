# @mongo-queue/cli

A command line to look after the queues and the workflows of [mongo-queue](../../README.md) from your terminal. It needs nothing deployed: only access to MongoDB.

Until the packages are published, run it from this repository with `pnpm cli` in place of `mongo-queue`.

## Contexts

Save each server and database once, under a name, then pick the one to work on:

```sh
mongo-queue context add acme-prod --uri "mongodb+srv://…" --db acme
mongo-queue context add globex-prod --uri "mongodb+srv://…" --db globex
mongo-queue context use acme-prod
```

The contexts are kept in `~/.config/mongo-queue/config.json`, readable only by you: like `~/.kube/config`, it holds the connection strings as they are, passwords included.

Every other command works on the current context, or on the one given with `--context`:

```sh
mongo-queue status
mongo-queue status --context globex-prod
```

## Status

`status` shows how many jobs each queue has, by status:

```
Context: acme-prod (database acme)
Schema version: 6

QUEUE     PENDING  RUNNING  COMPLETED  FAILED
emails          5        0        120       1
invoices        1        0         48       0
```

## Jobs

`jobs list` shows the jobs of a queue in one status: the failed ones unless you pass `--status`, the newest first, 20 unless you pass `--limit`.

```sh
mongo-queue jobs list --queue emails
```

```
ID                        NAME                   ATTEMPTS  FINISHED AT           REASON
6b2900cb5c5cfb62a5e20c89  sendOrderConfirmation         3  2026-03-01T09:05:02Z  Address rejected
```

With `--group` in place of `--queue`, it shows the jobs of a [group](../core/README.md#follow-a-group-of-jobs), in all its queues. With both, only those of the group in that queue.

`jobs show` prints one job with its payload and its life as a log: when it was enqueued, each attempt with how long it waited and ran, and why it failed.

```sh
mongo-queue jobs show 6b2900cb5c5cfb62a5e20c89
```

```
ID:        6b2900cb5c5cfb62a5e20c89
Queue:     emails
Name:      sendOrderConfirmation
Status:    completed
Attempts:  2

Payload:
{
  "orderNumber": 42
}

Lifecycle:
2026-03-01T09:00:00.400Z  enqueued
2026-03-01T09:00:00.412Z  attempt 1 started    waited 12ms
2026-03-01T09:00:02.412Z  attempt 1 failed     ran 2.0s     Provider is down
2026-03-01T09:00:03.500Z  attempt 2 started    waited 1.1s
2026-03-01T09:00:04.200Z  attempt 2 completed  ran 700ms

Finished 3.8s after it was enqueued
```

`jobs retry` makes a failed job run again, or all the failed jobs of a queue. A retried job gets one more attempt: if it fails, it is failed again.

```sh
mongo-queue jobs retry 6b2900cb5c5cfb62a5e20c89
mongo-queue jobs retry --queue emails
mongo-queue jobs retry --queue emails --yes
```

For a queue, it first says how many jobs it would retry, and in which context: it retries them only with `--yes`.

## Groups

`groups show` tells how far a group of jobs has got:

```sh
mongo-queue groups show import-7
```

```
Group: import-7

PENDING  RUNNING  COMPLETED  FAILED
      0        0         78       2

See the failed jobs with: mongo-queue jobs list --group import-7
```

## Workflows

`workflows list` shows the workflows in one status, the failed ones unless you pass `--status`, and only those of one definition with `--name`. `workflows show` prints one workflow with its input, what each step did, and after which steps it runs:

```sh
mongo-queue workflows list
mongo-queue workflows show 6b2900cb5c5cfb62a5e20c89
```

```
Steps:
STEP            STATUS       RAN    ATTEMPTS  AFTER                     JOB ID
reserveStock    completed    1.2s          1                            6b2900cb5c5cfb62a5e20c8a
chargeCard      completed    700ms         1                            6b2900cb5c5cfb62a5e20c8b
createShipment  failed       2.0s          3  chargeCard, reserveStock  6b2900cb5c5cfb62a5e20c8c
notifyCustomer  not started                   createShipment

Failed at createShipment: Provider is down
See its attempts with: mongo-queue jobs show 6b2900cb5c5cfb62a5e20c8c

Finished 6.1s after it started
```

A step with nothing under `AFTER` starts at once, so `reserveStock` and `chargeCard` do not wait for each other. For a failed workflow, the last line is the command that prints the attempts of the failed step one by one.

A workflow that failed because it did not finish in time has no failed step: `workflows show` prints its deadline and the reason.

`workflows retry` makes a failed workflow go on from where it stopped: the step that failed gets one more attempt, and the steps already completed are not run again.

```sh
mongo-queue workflows retry 6b2900cb5c5cfb62a5e20c89
```

## All the commands

As `mongo-queue` prints them when called without a command:

```
Usage: mongo-queue <command>

  context add <name> --uri <uri> --db <database>   Save a MongoDB server and database under a name
  context list                                     List the saved contexts
  context use <name>                               Make a context the current one
  context remove <name>                            Forget a context
  status                                           Show the jobs of each queue, by status
  jobs list --queue <queue> [--status <status>]    List the jobs of a queue, the failed ones unless told otherwise
  jobs list --group <group> [--status <status>]    List the jobs of a group, in all its queues unless --queue is given
  jobs show <id>                                   Show everything about one job, with its payload
  jobs retry <id>                                  Make a failed job run again
  jobs retry --queue <queue> --yes                 Make all the failed jobs of a queue run again
  groups show <group>                              Show how many jobs of a group are in each status
  workflows list [--status <status>]               List the workflows, the failed ones unless told otherwise
  workflows show <id>                              Show one workflow, with its input and what each step did
  workflows retry <id>                             Make a failed workflow go on from where it stopped

  status, jobs, groups and workflows work on the current context, or on the one given with --context <name>
```
