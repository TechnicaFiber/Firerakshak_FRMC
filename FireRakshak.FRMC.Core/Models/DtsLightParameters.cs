using System;

namespace FireRakshak.FRMC.Core.Models
{
    /// <summary>
    /// Optical module / laser parameters read from DTS hardware.
    /// Matches the fields queried via Packets 89, 93, and 96 in the DTS TCP protocol.
    /// </summary>
    public class DtsLightParameters
    {
        public double Temperature { get; set; } = 31.3;
        public double BiasVoltage { get; set; } = 44.6;
        public double LaserPulseCurrent { get; set; } = 200.0;
        public double PumpCurrent { get; set; } = 75.0;
        public int PulseWidth { get; set; } = 10;
        public bool Status1550 { get; set; } = true;
        public bool StatusPump { get; set; } = true;
        public bool StatusApd { get; set; } = true;
        public bool Success { get; set; } = true;
        public string? ErrorMessage { get; set; }
    }
}
