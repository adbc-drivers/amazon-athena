---
# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
{}
---

{{ cross_reference|safe }}
# Amazon Athena Driver {{ version }}

{{ heading|safe }}

This driver provides access to [Amazon Athena][athena] (commonly referred to
as just "Athena").

:::{note}
This project is not affiliated with Amazon.
:::

## Installation & Quickstart

:::{important}
This driver is available from Columnar's private driver registry. Before
installing it, create an account at
[cloud.columnar.tech](https://cloud.columnar.tech) and click to activate
a 14-day free trial. Then authenticate to the registry:

```bash
dbc auth login
```
:::

The driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install athena
```

## Connecting

No connection string is necessary to use the driver. Instead, make sure you are authenticated with AWS, and provide a path in S3 for where query results should be stored.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
  driver="athena",
  db_kwargs={
      "athena.output_location": "s3://my-example-bucket/"
  }
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.  See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

{{ footnotes|safe }}
