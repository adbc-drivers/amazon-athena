// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub(crate) mod datazone_vending;
pub(crate) mod default_chain;
pub(crate) mod profile_chain;
pub(crate) mod static_keys;

use crate::auth::select::Entry;
use aws_credential_types::provider::SharedCredentialsProvider;
use default_chain::DefaultChain;
use profile_chain::ProfileChain;
use static_keys::StaticKeys;

/// Every stage a `type` option can select to produce credentials; the first is the default.
pub(crate) static CREDENTIAL_STAGES: &[Entry<SharedCredentialsProvider>] = &[
    Entry::of::<DefaultChain>(),
    Entry::of::<StaticKeys>(),
    Entry::of::<ProfileChain>(),
];
