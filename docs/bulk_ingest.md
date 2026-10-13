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

# Bulk Ingest Implementation

Two options are added.

`athena.ingest.location`: an S3 path. Required for CREATE, CREATE/APPEND, and
REPLACE.
`athena.ingest.staging_location`: an S3 path. Required for CREATE/APPEND and
APPEND.

CREATE: the data is uploaded as Parquet files directly under
`athena.ingest.location`, which is required for this operation.

CREATE/APPEND: determine if the table exists or not; if it does, follow
APPEND, else follow CREATE.

REPLACE: drop the table (`DROP TABLE IF EXISTS`), then follow CREATE.

APPEND: the data is uploaded as Parquet files to a randomly generated
directory under `athena.ingest.staging_location`, and then a `CREATE EXTERNAL
TABLE` is executed to create a temporary table using a generated (UUID)
name. An `INSERT INTO ... SELECT * FROM ...` is executed. Finally, the
temporary files are removed from `staging_location`.

## Notes

Use
https://github.com/adbc-drivers/driverbase-rs/blob/main/driverbase/src/bulk_ingest.rs
(which is already a dependency) to manage bulk ingest state.

Reference
https://github.com/adbc-drivers/driverbase-go/blob/main/driverbase/bulk_ingest.go
(which is in Go, but can be translated) to manage the bulk ingest operation.

## References

CREATE TABLE: https://docs.aws.amazon.com/athena/latest/ug/create-table.html
DROP TABLE: https://docs.aws.amazon.com/athena/latest/ug/drop-table.html
