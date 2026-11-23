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

use adbc_core::error::Result;

/// The work to go from a stage's input to a useful intermediate credential.
/// A stage holds its own configuration; its input is only the previous
/// stage's output, or `()` for a first stage. A pipeline is a chain of stages
/// built with [`AuthStage::then`], and is itself a stage.
pub(crate) trait AuthStage<In> {
    type Out;

    fn run(&self, input: In) -> Result<Self::Out>;

    fn then<B: AuthStage<Self::Out>>(self, next: B) -> AuthStageChain<Self, B>
    where
        Self: Sized,
    {
        AuthStageChain {
            first: self,
            second: next,
        }
    }
}

pub(crate) struct AuthStageChain<A, B> {
    first: A,
    second: B,
}

impl<In, A, B> AuthStage<In> for AuthStageChain<A, B>
where
    A: AuthStage<In>,
    B: AuthStage<A::Out>,
{
    type Out = B::Out;

    fn run(&self, input: In) -> Result<B::Out> {
        self.second.run(self.first.run(input)?)
    }
}

impl<In, Out> AuthStage<In> for Box<dyn AuthStage<In, Out = Out>> {
    type Out = Out;

    fn run(&self, input: In) -> Result<Out> {
        (**self).run(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorHelper;
    use adbc_core::error::{Error, Result, Status};
    use driverbase::error::ErrorHelper as _;
    use googletest::prelude::*;

    struct Append(&'static str);

    impl AuthStage<String> for Append {
        type Out = String;

        fn run(&self, input: String) -> Result<String> {
            Ok(input + self.0)
        }
    }

    struct Seed(&'static str);

    impl AuthStage<()> for Seed {
        type Out = String;

        fn run(&self, (): ()) -> Result<String> {
            Ok(self.0.to_string())
        }
    }

    struct Fails;

    impl AuthStage<String> for Fails {
        type Out = String;

        fn run(&self, _: String) -> Result<String> {
            Err(ErrorHelper::invalid_argument()
                .context("run stage")
                .message("stage failed")
                .to_adbc())
        }
    }

    #[test]
    fn test_hands_each_output_to_the_next_stage_in_order() {
        let pipeline = Seed("a").then(Append("b")).then(Append("c"));

        assert_that!(pipeline.run(()), ok(eq("abc")));
    }

    #[test]
    fn test_runs_a_chain_as_a_stage() {
        let inner = Append("b").then(Append("c"));
        let pipeline = Seed("a").then(inner).then(Append("d"));

        assert_that!(pipeline.run(()), ok(eq("abcd")));
    }

    #[test]
    fn test_chains_a_boxed_stage() {
        let first: Box<dyn AuthStage<(), Out = String>> = Box::new(Seed("a"));

        let pipeline = first.then(Append("b"));

        assert_that!(pipeline.run(()), ok(eq("ab")));
    }

    #[test]
    fn test_returns_the_failing_stage_error_unchanged() {
        let pipeline = Seed("a").then(Fails).then(Append("b"));

        assert_that!(
            pipeline.run(()),
            err(all![
                field!(&Error.status, eq(Status::InvalidArguments)),
                field!(
                    Error.message,
                    eq("[athena] could not run stage: stage failed")
                )
            ])
        );
    }
}
