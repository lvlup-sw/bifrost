import { defineJob } from "../../../../contracts/sdk/dist/fetch.js";

const shape = {parse(value) {
  if (typeof value !== 'object' || value === null || Object.keys(value).length!==2 ||
      !Number.isSafeInteger(value.count) || value.count < 0 ||
      !Array.isArray(value.tags) || value.tags.length>4 ||
      !value.tags.every(t=>Number.isInteger(t) && t>=0 && t<=100)) throw new Error('invalid');
  return value;
}};
export const typedJobs = (contracts) => contracts.map(contract => defineJob({
  contract, input:shape, result:shape,
  run: data => ({ count:contract.jobName==="add" ? data.count+1 : data.count*2,tags:[] })
}));
