# 0024: One statement of a queue's policy lists its topics

Status: Accepted

## Context

SNS delivers to a queue only when the queue's policy allows the topic, and drops the messages otherwise
without telling anyone. Provisioning added a statement for each topic, with an id made from the topic's
ARN. SQS [allows](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html)
20 statements and 8,192 bytes in a policy (AWS refused 21 on 2026-12-23, docs/parity X7), so a queue took
at most 20 topics (#439).

SQS has no call that changes a part of a policy: whoever changes it reads all of it and writes all of it
back, and a read may be up to a minute old (#425).

## Decision

* **One statement, `fanferro-sns-topics`, lists the topics** as the values of `aws:SourceArn` under
  `ArnEquals`, of which IAM needs
  [one to match](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_condition-logic-multiple-context-keys-or-values.html).
  It is one condition however many values it has. The 8,192 bytes bound it now: about 100 topics with names
  of 40 characters, 134 with names of 20, and 26 with the longest names SNS allows (256).
* **Beyond that, an error before the write says what to change.** More statements do not help, since the
  bytes are the whole policy's. A pattern would, but it lets topics send that nobody subscribed, so it is
  the application's to write, into the queue's own `policy`. To make room for it, a list that does not fit
  leaves out topics that other statements allow, as few as it can: once the pattern is removed again, these
  have no permission until their subscriptions are provisioned. The report says how many left. A policy that
  was over the quota when read, or that lists no topic, is left for SQS to judge.
* **Topics are what counts, not statements.** What a client remembers of its recent writes (#425), what
  it adds, removes and prunes, all goes by topic. The statements for single topics that versions up to
  0.12 wrote are read like the list. The next write that is due for another reason merges them into it;
  how topics are grouped is never drift, nor a reason to write.
* **A statement is fanferro's only when it is exactly what fanferro writes.** One with an id of fanferro's
  that somebody narrowed, widened or turned into a `Deny` is theirs, and stays as it is. When it has the id
  of the list, the list gets `fanferro-sns-topics-2`. (Before, the id alone decided.)
* **The id keeps the prefix `fanferro-sns-`**, so that an older fanferro that shares the queue keeps the list
  when it writes the policy of a queue spec.
* **A client remembers all topics of the policy it wrote last**, those of other processes too, for the
  two minutes it remembers its own. They go into its next write, but are no reason to write: whether to add
  or remove something is decided from the policy as read and the client's own changes. Only topic ARNs are
  remembered, not a pattern somebody added to the list. A topic of another process that somebody has since
  moved into an edited statement (narrowed the list, say) is not listed again.
* A write that SQS refused is forgotten: merged into the next one, it could make SQS refuse that too. One
  without an answer may have applied or not, so neither is assumed: a topic counts as allowed again only once
  SQS confirmed the write, and one whose removal failed is not removed along with a later change, since
  another process may count on it by then.

## Two writers

With either form, a process that writes back a policy from before another's change drops that change: a
statement then, an entry of the list now. The unit of the race is the whole policy, so the list by itself
loses neither more nor less. Remembering the others' topics makes it lose less. In a simulation, two
processes each subscribed up to four topics of their own to one queue (4,000 runs of 8 subscriptions, with
reads 0 to 60 seconds old). With up to 5 seconds between subscriptions, 35% of the topics had no permission
at the end, against 40% before; with up to 40 seconds, 9% against 11%. The new form came out worse in 4 and
14 runs and better in 652 and 308. With reads that are up to date, neither lost any. So the advice stays:
subscribe a queue from one place, or provision again a minute later.

What is new: a topic that another process removes within two minutes of this client writing a policy that
lists it comes back with this client's next write. A permission left over is harmless without a
subscription, and `prune_topic_permissions()` removes it; a lost one loses messages.

## Alternatives

* `ArnLike` with a pattern or `aws:SourceAccount`, which AWS suggests for a queue with several topics: any
  topic of the account could then deliver once subscribed.
* A list only from the 21st topic on, or several lists by a hash of the topic: more forms to read, for the
  same race.
* Writing only to merge old statements: it adds writes, and with them races, for no gain.

## Consequences

* An older fanferro takes the listed topics for allowed, and adds a statement for each new one of its own,
  which the next write of a newer one merges. Its `subscription.delete()` and `prune_topic_permissions()` do
  not see the list, so they leave the permission; a newer fanferro's prune removes it. For two minutes after
  it subscribed a topic, it may write that topic's statement again beside the list when it changes the policy.
* A `Deny` is not evaluated, as before: a topic it refuses counts as allowed when the list has it.
* A client that knew the policy full still finds it so for up to two minutes after another process made room,
  when it removes a topic as well: an error that says so, rather than a guess at what the other removed.
* AWS's SNS guide describes one statement for each topic, and the quota of 10 conditions could have counted
  values. It does not: on 2026-12-23 SQS took lists of 11, 21 and 100 topics, and SNS delivered for the last of
  each. All of 25 topics that provisioning listed one after another in one statement delivered, and one taken off
  the list no longer did (docs/parity X7, scenario `sns.topic_lists` of `scripts/probe_backends.py`).
