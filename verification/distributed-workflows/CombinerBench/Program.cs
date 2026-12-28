using System.Globalization;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
if (args.Length != 5 || !File.Exists(Path.Combine(args[0], "combiner-fixture")))
{
    throw new ArgumentException("Run sustained_probe.py with a disposable cluster.");
}

await Sustained.RunAsync(args);
