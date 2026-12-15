---
title: "Selection and feedback"
---

| Type | Responsibility |
| --- | --- |
| `IAgentSelector` | Select a candidate and accept outcome feedback |
| `ThompsonSamplingAgentSelector` | Sample from the candidate beliefs for the task |
| `KeywordTaskFeatureExtractor` | Derive task features from text |
| `InMemoryBeliefStore` | Retain updates within the process lifetime |

Inspect the [selector implementation](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Infrastructure/Selection/ThompsonSamplingAgentSelector.cs) for the inputs and result types. A selection result describes the choice. A later call to `RecordOutcomeAsync` supplies the observation. See the [worked example](/bifrost/examples/thompson-sampling/).
