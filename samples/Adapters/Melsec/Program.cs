using RegWeave.Core;
using RegWeave.Examples.Melsec;

await using var device = MelsecControllerDevice.Create("MELSEC example", new MelsecEndpoint(81), simulation: true);
var lot = device.Define<short>("LotSequence", MelsecAreas.W, 0);
var slot = device.Define<short>("SlotSequence", MelsecAreas.W, 1);
var report = device.OutputBlock(device.Define<byte[]>("Report", MelsecAreas.W, 0, layout: new(16, 2)));
var lotField = report.CreateField(lot);
var slotField = report.CreateField(slot);
var reportReady = device.Output(device.Define<bool>("ReportReady", MelsecAreas.B, 0), OutputDeliveryPolicy.Command);

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
var token = deadline.Token;
await device.StartAsync(token);
await device.WaitForReadyAsync(token);

var payload = report.CreatePayload();
lotField.Write(payload, 13);
slotField.Write(payload, 7);
report.Stage(payload);
var reportDelivery = await report.CommitAsync(token);
if (!reportDelivery.IsFinal || reportDelivery.Outcome != RegisterCommitOutcome.TransportSucceeded)
    throw new InvalidOperationException($"Report delivery was not confirmed: {reportDelivery.Result.Status}.");

var staged = reportReady.Stage(true);
var request = (await reportReady.CommitStagedAsync(staged, token)).Result;
if (!request.IsFinal || request.Outcome != RegisterCommitOutcome.TransportSucceeded)
    throw new InvalidOperationException($"Report request delivery was not confirmed: {request.Result.Status}.");

var lotRead = (await device.ReadAsync(lot, token)).Result;
var slotRead = (await device.ReadAsync(slot, token)).Result;
if (!lotRead.HasValue || lotRead.Quality != SignalQuality.Good || lotRead.Value != 13 ||
    !slotRead.HasValue || slotRead.Quality != SignalQuality.Good || slotRead.Value != 7)
    throw new InvalidOperationException("Report readback did not match the typed fields sent.");

await device.StopAsync(token);
Console.WriteLine("MELSEC: typed block delivered before the request; verified both fields by direct readback.");
