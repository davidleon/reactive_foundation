Scientific debugging is a systematic process of finding and fixing software bugs. It involves the following steps:

1. Observe

The first step is to observe the bug. This means gathering as much information as possible about the error. What are the symptoms? When does it happen? What are the inputs that cause it? The goal is to collect reproducible evidence of the problem.

To achieve detailed observation, leverage the `niche_logging` library. Configure the logging levels and handlers through `logging_config.yaml` to provide sufficient detailed information. This allows for fine-grained control over what information is logged, helping to pinpoint the exact conditions and data states leading to the bug.

2. Hypothesis

Based on the observations, you form a hypothesis about the root cause of the bug. This is an educated guess about why the code is behaving unexpectedly. Your hypothesis should be specific and testable.

3. Verify

Next, you verify your hypothesis. This involves running experiments to prove or disprove your theory. You might add print statements, use a debugger, or write a unit test that isolates the suspected problem. If your experiment confirms the hypothesis, you've likely found the bug. If it doesn't, you go back to the hypothesis step with your new observations.

4. Apply Fix

Once you've verified the cause, you apply a fix. This means writing new code to correct the bug. The fix should be as minimal and targeted as possible to avoid introducing new problems.

5. Review

Finally, after applying the fix, you review your work. This involves testing the code again to ensure the original bug is gone and that no new bugs were introduced. It's also a good practice to consider how similar bugs could be prevented in the future, perhaps by adding a new test case or refining the design.
