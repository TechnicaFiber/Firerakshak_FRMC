using FireRakshak.FRMC.UpdateAgent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

// Register the update service
builder.Services.AddHostedService<UsbUpdateService>();

// Configuration for update paths
builder.Services.Configure<UpdateOptions>(builder.Configuration.GetSection("UpdateOptions"));

var host = builder.Build();
host.Run();

namespace FireRakshak.FRMC.UpdateAgent
{
    public class UpdateOptions
    {
        public string DeviceId { get; set; } = "ABCD123";
        public string MountRoot { get; set; } = "/usb/"; // Common Linux mount root
        public string UpdateFileName { get; set; } = "ABCD123.zip";
        public string ForceUpdateFileName { get; set; } = "ABCD123_f.zip";
        public string InstallPath { get; set; } = "/data/frmc";
        public string TempPath { get; set; } = "/dev/shm/frmc_update";
        public string OtaStagingPath { get; set; } = "/dev/shm/frmc_ota";
        public string OtaStatusPath { get; set; } = "/dev/shm/frmc_ota/status.json";
        public string MainServiceName { get; set; } = "frmc.service";
        public string AgentServiceName { get; set; } = "update_agent.service";
        public string BackupPath { get; set; } = "/data/backup";
        public string LocalSecurityLogPath { get; set; } = "/data/var_log/security_audit.log";
        public string[] AuthorizedUsbSerialIds { get; set; } = new[] { "040177e3e701364b6b3d2a23d9cd2b7da3e603538055652b809020a8629fc3ac42d200000000000000000000008c79c3ff05671891558107b2328cd0" };
        public string AppUser { get; set; } = "admin";
        public string HostExecutableName { get; set; } = "FireRakshak.FRMC.Host";
        public string ConfigFileName { get; set; } = "config.json";
        public string PublicKeyPath { get; set; } = "/etc/frmc/keys/frmc_pubkey.pem";
        public string EncryptionSalt { get; set; } = "Sinnov8_FRMC_Industrial_2026";
        public string PackageTransportKey { get; set; } = "Sinnov8_FRMC_USB_Pkg_2026";
    }
}
