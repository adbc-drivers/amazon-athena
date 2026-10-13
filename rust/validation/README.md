<!-- Copyright (c) 2026 ADBC Drivers Contributors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

          http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. -->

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
