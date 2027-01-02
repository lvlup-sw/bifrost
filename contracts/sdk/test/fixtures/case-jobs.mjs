import cases from "./worker-protocol/cases.json" with { type: "json" };

/** The four jobs of the handler-protocol cases. */
export const caseJobs = () => {
  const run = {
    echo: (input, context) => input?.identity === true ? {
      invocationId: context.invocationId,
      workId: context.workId,
      effectScope: context.effectScope,
      generation: context.generation,
      attempt: context.attempt,
      operationKey: context.operationKey,
      input,
    } : input,
    fail: () => {
      throw new Error("The case job fails.");
    },
    yield: (_, context) => context.yieldUntil(new Date("2100-01-01T00:00:00Z"), "later"),
    memo: async (_, context) => ({ value: await context.memo("sub", () => "computed") }),
  };
  return cases.contracts.map((contract) => ({ contract, run: run[contract.jobName] }));
};
