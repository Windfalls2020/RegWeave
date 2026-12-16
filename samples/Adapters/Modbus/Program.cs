using RegWeave.Core;
using RegWeave.Examples.Modbus;

var device = ModbusControllerDevice.CreateTcp("Modbus example", new ModbusTcpEndpoint("127.0.0.1"), simulation: true);
var reading = device.Define<float>("Reading", ModbusAreas.InputRegister, 0, RegisterAccess.ReadOnly);
await Exercise<float>.RunAsync(device, reading, 23.5f);
