// Entry point for the fraud worker: wires up the consumer services.
var builder = Host.CreateApplicationBuilder(args);

var host = builder.Build();
host.Run();
