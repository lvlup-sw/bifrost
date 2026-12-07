// Copyright (c) Levelup Software. All rights reserved.

namespace Bifrost.Ontology.Tests.Actions;

public class ConstraintEvaluationLocationTests
{
    // The canonical home of ConstraintEvaluation is Bifrost.Ontology.Actions.
    [Test]
    public async Task ConstraintEvaluation_LivesInActionsNamespace()
    {
        var ontologyAssembly = System.Reflection.Assembly.Load("Bifrost.Ontology");

        var actionsType = ontologyAssembly.GetType(
            "Bifrost.Ontology.Actions.ConstraintEvaluation",
            throwOnError: false);

        await Assert.That(actionsType).IsNotNull();
        await Assert.That(actionsType!.Namespace).IsEqualTo("Bifrost.Ontology.Actions");
    }
}
