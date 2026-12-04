// =============================================================================
// Type-level assertions over the published data modules.
//
// `npm run check:zod` checks this file alongside Generated/zod. The property
// under test: the static type of a published constant is read-only, so an
// importer cannot change the table that the other importers read, and the type
// still names the contract values (a state is a DesignUnitLifecycleStateV1, not
// any string). Nothing calls the function below; each `@ts-expect-error` fails
// the check when the write it marks becomes legal.
// =============================================================================

import { DESIGN_UNIT_LIFECYCLE } from "../Generated/zod/DesignUnitLifecycle.js";
import type { DesignUnitLifecycleStateV1 } from "../Generated/zod/DesignUnitLifecycleStateV1.js";

/** The constraint that turns a computed `false` into a build failure. */
type Assert<T extends true> = T;

/** `true` when `T` and `U` are mutually assignable, `false` otherwise. */
type MutuallyAssignable<T, U> = [T] extends [U] ? ([U] extends [T] ? true : false) : false;

type State = (typeof DESIGN_UNIT_LIFECYCLE)["states"][number]["state"];
type To = (typeof DESIGN_UNIT_LIFECYCLE)["transitions"][number]["to"];

export type StateNamesTheContractValues = Assert<MutuallyAssignable<State, DesignUnitLifecycleStateV1>>;
export type ToNamesTheContractValues = Assert<MutuallyAssignable<To, DesignUnitLifecycleStateV1>>;

export function writesThatMustNotTypeCheck(): void {
  // @ts-expect-error The transitions of the table are read-only.
  DESIGN_UNIT_LIFECYCLE.transitions.push({ to: "settled", trigger: { eventType: "x" } });
  // @ts-expect-error A state entry of the table is read-only.
  DESIGN_UNIT_LIFECYCLE.states[0].initial = false;
  // @ts-expect-error The trigger of a transition is read-only.
  DESIGN_UNIT_LIFECYCLE.transitions[0].trigger.eventType = "x";
}
