<!-- Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved. -->

# Validation Suite Setup

You need to be authenticated with the AWS CLI (`aws sso login`) and probably
need to have `AWS_PROFILE` and `AWS_REGION` set in your shell.

## Using clusters in CI

Follow this blog post to create a role. The `AWS_ROLE` and `AWS_ROLE_SESSION_NAME`
secrets should be added as GitHub environment secrets for CI.

https://aws.amazon.com/blogs/security/use-iam-roles-to-connect-github-actions-to-actions-in-aws/

However, authorize _all branches_ on this repo to access the cluster, not just
`main`.  Unfortunately, this means PRs from individuals still can't be tested,
but PRs from contributors (who do not use a fork) can be.
