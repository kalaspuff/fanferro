# 0022: The memory broker enforces resource policies

Status: Accepted

## Context

The memory broker accepted `Policy` attributes and ignored them, and knew one account. A test of a
subscription whose queue policy did not allow the topic passed, while on AWS SNS drops every message
without telling anyone. A partner's topic delivering to one's queue, with the policies of both sides and
the confirmation of the subscription, could not be tested at all (#398).

## Decision

* Queues, topics and subscriptions belong to accounts, and a client acts as the account of its
  `account_id`. Two clients of one broker are the two sides of an integration, with the API the
  application uses; `create_topic` and `create_queue` with `owner=` make the other side's resources as
  `create_bucket` does, for tests that need no client of it.
* **SNS deliveries need the queue policy's `Allow`, for topics of the queue's own account too.** SNS is a
  service principal, not the account, so nothing else grants it. This breaks tests that subscribed a queue
  without the permission; such an application loses its messages on AWS.
* **What an account does with its own queues and topics is not checked.** On AWS, IAM policies of users and
  roles decide that, which the broker does not know; enforcing only a resource policy's `Deny` statements
  would refuse callers over conditions it cannot evaluate (a VPC endpoint, an organisation).
* Policies are evaluated as IAM documents it, by code of its own (`backend/memory/access.rs`): fanferro's
  reading of queue policies while provisioning (`provision/policy_doc.rs`) decides whether to add a
  statement, and sharing the code would hide its mistakes from every test.
* A condition key the broker has no value for is evaluated as IAM evaluates one missing from the request
  (on AWS some of them, such as `aws:PrincipalType`, never are). A statement that names a user or role of
  an account, as principal or in a condition on `aws:PrincipalArn`, counts for the account when it allows,
  and not when it denies.
* Policies keep to the quotas and the grammar AWS documents, or are refused.
* A subscription that another account removed stays deleted for 72 hours, in which its owner cannot make it
  again, as AWS re:Post says; the guides of SNS do not mention it.
* Where AWS documents no answer, the broker gives the stricter one, so that a test fails rather than
  production, and docs/parity names it (X1-X7).

## Consequences

* Every delivery evaluates a policy, which is parsed once, when it is set: well under a microsecond.
* Tests that need a role's or an organisation's permissions still need AWS, or MiniStack with `AUTH=true`.
