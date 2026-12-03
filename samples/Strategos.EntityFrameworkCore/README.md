# Scoped EF Core handler

This sample ports the Bifrost SQLite indexing caller to the Strategos local dispatcher.

```sh
dotnet run -c Release --project samples/Strategos.EntityFrameworkCore
```

The app registers its SQLite context with `AddDbContext`. The typed worker binding opens an asynchronous DI scope for each attempt and awaits the handler before disposing that scope. Each handler resolves its own context. A retained open connection keeps the shared in-memory SQLite database available to every scope.

The pool uses the document ID as a fairness key within the authenticated tenant. One attempt can run for a document at a time. The second slot can serve a different document. The handler saves the indexed word count and operation ID in one call to `SaveChangesAsync`. A repeated operation keeps the same operation ID and receives a separate dispatch invocation.

The app commits the documents before it sweeps for unindexed work. Admission adds work to the process-local queue. The database tells a later sweep which documents still need indexing. A restart sweep needs a persistent database because closing the last connection destroys this sample's SQLite data.

The normal run verifies five committed operations, six distinct handler contexts, a skipped repeat, and an empty follow-up sweep. EF Core stays in the sample project.
