#if WITH_GENERATOR
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.FindSymbols;
using Microsoft.CodeAnalysis.Rename;
using Microsoft.CodeAnalysis.Text;
#endif
using Bifrost.Services;
using Bifrost.Services.Routes;

GuardProbe.Verify();
#if WITH_GENERATOR
await Navigation.VerifyAsync();
Console.WriteLine($"Compiled catalog {Catalog.CompiledService.Digest}");

[Service("probe")]
internal static partial class Catalog
{
    public static Pool Mail { get; } = new("mail");

    public static Job<int, int> Send { get; } = new("send", 1)
    {
        InputSchema = "probe.value",
        ResultSchema = "probe.value",
        Pool = Mail,
        HandlerKey = "probe.send",
        Recovery = JobRecovery.Idempotent,
    };
}

internal static class Navigation
{
    public static async Task VerifyAsync()
    {
        using var workspace = new AdhocWorkspace();
        var source = SourceText.From(File.ReadAllText("DesignInput.txt"));
        var project = workspace.AddProject("Navigation", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(Bifrost.Experimental.WorkflowContext).Assembly.Location))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(Bifrost.Execution.WorkflowSignal<>).Assembly.Location))
            .AddMetadataReference(MetadataReference.CreateFromFile(System.Reflection.Assembly.Load("System.Runtime").Location));
        var additional = project.AddAdditionalDocument("DesignInput.cs", source);
        var document = additional.Project.AddDocument("Guarded.cs", source);
        var use = source.ToString().LastIndexOf("state", StringComparison.Ordinal);
        var symbol = await SymbolFinder.FindSymbolAtPositionAsync(document, use);
        if (symbol is not IParameterSymbol { Name: "state" } ||
            symbol.Locations.Single().SourceSpan.Start != source.ToString().IndexOf("state", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Go to definition missed the state parameter.");
        }

        var solution = await Renamer.RenameSymbolAsync(document.Project.Solution, symbol, new SymbolRenameOptions(), "invoice");
        var edited = await solution.GetDocument(document.Id)!.GetTextAsync();
        var isolated = await solution.GetAdditionalDocument(additional.Id)!.GetTextAsync();
        if (edited.ToString() != source.ToString().Replace("state", "invoice", StringComparison.Ordinal) ||
            !isolated.ContentEquals(source) || additional is Document)
        {
            throw new InvalidOperationException("Unexpected rename or additional-file binding.");
        }

        Console.WriteLine("Roslyn navigated from use to parameter and renamed both occurrences. Additional input stayed plain text.");
    }
}
#endif
