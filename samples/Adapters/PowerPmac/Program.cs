using RegWeave.Core;
using RegWeave.Examples.PowerPmac;

var device = PowerPmacControllerDevice.Create("Power PMAC example", new PowerPmacEndpoint("127.0.0.1"), simulation: true);
var position = new RegisterDefinition<float>("Position", PowerPmacBindings.FData(0), RegisterAccess.ReadOnly);
await Exercise<float>.RunAsync(device, position, 12.5f);
