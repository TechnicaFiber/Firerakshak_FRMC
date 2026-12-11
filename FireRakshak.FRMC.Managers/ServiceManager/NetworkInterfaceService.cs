using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace FireRakshak.FRMC.Managers.ServiceManager;

public class NetworkInterfaceService
{
    private readonly ILogger<NetworkInterfaceService>? _logger;

    public NetworkInterfaceService(ILogger<NetworkInterfaceService>? logger = null)
    {
        _logger = logger;
    }

    public List<EthernetInterfaceInfo> GetAvailableInterfaces()
    {
        var result = new List<EthernetInterfaceInfo>();

        var interfaces = NetworkInterface.GetAllNetworkInterfaces()
            .Where(ni =>
                ni.NetworkInterfaceType == NetworkInterfaceType.Ethernet ||
                ni.NetworkInterfaceType == NetworkInterfaceType.GigabitEthernet ||
                ni.NetworkInterfaceType == NetworkInterfaceType.Wireless80211)
            .ToList();

        foreach (var ni in interfaces)
        {
            var ipv4 = ni.GetIPProperties()
                .UnicastAddresses
                .FirstOrDefault(a => a.Address.AddressFamily == AddressFamily.InterNetwork);

            result.Add(new EthernetInterfaceInfo
            {
                InterfaceName = ni.Name,
                Description = ni.Description,
                MacAddress = FormatMacAddress(ni.GetPhysicalAddress().ToString()),
                IpAddress = ipv4?.Address.ToString() ?? "Not assigned",
                Status = ni.OperationalStatus.ToString()
            });
        }

        return result;
    }

    public string? GetLiveIPv4(string interfaceName)
    {
        var ni = NetworkInterface.GetAllNetworkInterfaces()
            .FirstOrDefault(n =>
                n.Name.Equals(interfaceName, StringComparison.OrdinalIgnoreCase));

        if (ni == null)
            return null;

        var ipv4 = ni.GetIPProperties()
            .UnicastAddresses
            .FirstOrDefault(a => a.Address.AddressFamily == AddressFamily.InterNetwork);

        return ipv4?.Address.ToString();
    }

    public void ApplyStaticIp(
      string iface,
      string ip,
      string mask,
      string gateway,
      string dns)
    {
#if WINDOWS
    ApplyWindowsStaticIp(iface, ip, mask, gateway, dns);
#else 
        ApplyLinuxStaticIp(iface, ip, mask, gateway, dns);
#endif
    }


#if WINDOWS
private void ApplyWindowsStaticIp(
    string iface,
    string ip,
    string mask,
    string gateway,
    string dns)
{
    RunCommand("netsh",
        $"interface ip set address name=\"{iface}\" static {ip} {mask} {gateway}");

    RunCommand("netsh",
        $"interface ip set dns name=\"{iface}\" static {dns}");
}
#else

    private void ApplyLinuxStaticIp(
        string iface,
        string ip,
        string mask,
        string gateway,
        string dns)
    {
        _logger?.LogInformation("Applying Linux static IP to {Interface}: {IP}/{Mask}, Gateway: {Gateway}, DNS: {DNS}",
            iface, ip, mask, gateway, dns);

        int cidr = MaskToCidr(mask);

        // Try to find the connection name for this interface
        string conName = FindConnectionName(iface);
        _logger?.LogInformation("Resolved interface {Interface} to connection name {ConnectionName}", iface, conName);

        var modifyArgs = $"connection modify \"{conName}\" ipv4.method manual ipv4.addresses {ip}/{cidr}";

        if (!string.IsNullOrWhiteSpace(gateway))
            modifyArgs += $" ipv4.gateway {gateway}";
        else
            modifyArgs += " ipv4.gateway \"\"";

        if (!string.IsNullOrWhiteSpace(dns))
            modifyArgs += $" ipv4.dns {dns}";
        else
            modifyArgs += " ipv4.dns \"\"";

        RunCommand("sudo", $"nmcli {modifyArgs}");

        RunCommand("sudo", $"nmcli connection up \"{conName}\"");
    }

    private string FindConnectionName(string iface)
    {
        string output = RunCommand("nmcli", "-t -f NAME,DEVICE connection show");

        var lines = output.Split(new[] { '\n', '\r' }, StringSplitOptions.RemoveEmptyEntries);

        foreach (var line in lines)
        {
            var parts = line.Split(':');
            if (parts.Length < 2)
                continue;

            string first = parts[0].Trim();
            string second = parts[1].Trim();

            // Case 1: NAME:DEVICE
            if (second.Equals(iface, StringComparison.OrdinalIgnoreCase))
                return first;

            // Case 2: DEVICE:NAME
            if (first.Equals(iface, StringComparison.OrdinalIgnoreCase))
                return second;
        }

        _logger?.LogWarning(
            "Could not find nmcli connection for interface {Interface}, falling back to interface name",
            iface);

        return iface;
    }
#endif

    public void ApplyPersistentIp(string iface, string ip, string mask, string gateway)
    {
        _logger?.LogInformation("Applying Persistent IP to {Interface}: {IP}/{Mask}, Gateway: {Gateway}",
            iface, ip, mask, gateway);

        int cidr = MaskToCidr(mask);
        
        // Try to locate script in multiple potential locations
        string[] searchPaths = new[]
        {
            Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Scripts", "setup_ip.sh"),
            Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "setup_ip.sh"),
            "/usr/local/bin/setup_ip.sh"
        };

        string scriptPath = "";
        foreach (var path in searchPaths)
        {
            if (File.Exists(path))
            {
                scriptPath = path;
                break;
            }
        }

        if (string.IsNullOrEmpty(scriptPath))
        {
            string errorMsg = $"Critical: setup_ip.sh not found. Searched in: {string.Join(", ", searchPaths)}";
            _logger?.LogError(errorMsg);
            throw new FileNotFoundException(errorMsg);
        }

        // Ensure script is executable and has correct line endings (Linux only)
        if (!OperatingSystem.IsWindows())
        {
            _logger?.LogInformation("Cleaning line endings and executing script via bash: {Path}", scriptPath);
            
            try
            {
                // 1. Fix line endings (CRLF -> LF) directly in C# to avoid 'sed' quoting issues
                string content = File.ReadAllText(scriptPath);
                if (content.Contains("\r\n"))
                {
                    _logger?.LogInformation("Detected Windows line endings, converting to Linux format...");
                    File.WriteAllText(scriptPath, content.Replace("\r\n", "\n"));
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Failed to normalize line endings for {Path}. Continuing anyway...", scriptPath);
            }
            
            // 2. Ensure it's executable
            RunCommand("sudo", $"chmod +x \"{scriptPath}\"");
            
            // 3. Execute with bash
            RunCommand("sudo", $"bash \"{scriptPath}\" set \"{iface}\" \"{ip}\" \"{cidr}\" \"{gateway}\"");
        }
        else
        {
            _logger?.LogWarning("Persistent IP configuration via script is only supported on Linux.");
            RunCommand("netsh", $"interface ip set address name=\"{iface}\" static {ip} {mask} {gateway}");
        }
    }

    private static int MaskToCidr(string mask)
    {
        try
        {
            return mask.Split('.')
                .Select(octet => Convert.ToString(int.Parse(octet), 2))
                .Sum(binary => binary.Count(c => c == '1'));
        }
        catch (Exception)
        {
            return 24; // Default fallback
        }
    }
    public string? ResolveInterfaceByMac(string macAddress)
    {
        if (string.IsNullOrWhiteSpace(macAddress))
            return null;

        // Normalize MAC address format (remove separators and convert to uppercase)
        string normalizedTarget = NormalizeMac(macAddress);
        if (string.IsNullOrEmpty(normalizedTarget))
            return null;

        try
        {
            var interfaces = NetworkInterface.GetAllNetworkInterfaces()
     .Where(ni =>
         ni.NetworkInterfaceType == NetworkInterfaceType.Ethernet ||
         ni.NetworkInterfaceType == NetworkInterfaceType.GigabitEthernet ||
         ni.NetworkInterfaceType == NetworkInterfaceType.Wireless80211)
     .ToList();


            foreach (var ni in interfaces)
            {
                var physicalAddress = ni.GetPhysicalAddress();
                string niMac = NormalizeMac(physicalAddress.ToString());

                if (string.Equals(niMac, normalizedTarget, StringComparison.OrdinalIgnoreCase))
                {
                    return ni.Name;
                }
            }
        }
        catch (Exception)
        {
            // Failed to enumerate interfaces
        }

        return null;
    }
    private static string NormalizeMac(string mac)
    {
        if (string.IsNullOrWhiteSpace(mac))
            return string.Empty;

        return mac
            .Replace("-", "")
            .Replace(":", "")
            .Replace(".", "")
            .ToUpperInvariant();
    }

    private string RunCommand(string fileName, string arguments)
    {
        _logger?.LogDebug("Running command: {FileName} {Arguments}", fileName, arguments);

        var psi = new ProcessStartInfo
        {
            FileName = fileName,
            Arguments = arguments,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true
        };

        try
        {
            using var process = Process.Start(psi);
            if (process == null) return string.Empty;

            string output = process.StandardOutput.ReadToEnd();
            string error = process.StandardError.ReadToEnd();
            process.WaitForExit();

            if (process.ExitCode != 0)
            {
                string combinedError = !string.IsNullOrWhiteSpace(error) ? error : (!string.IsNullOrWhiteSpace(output) ? output : $"Exit code {process.ExitCode}");
                _logger?.LogError("Command failed with exit code {ExitCode}. Error: {Error}", process.ExitCode, combinedError);
                throw new Exception(combinedError);
            }
            else if (!string.IsNullOrWhiteSpace(error))
            {
                _logger?.LogWarning("Command succeeded but had error output: {Error}", error);
            }

            return output.Trim();
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Exception running command {FileName} {Arguments}", fileName, arguments);
            throw;
        }
    }

    private static string FormatMacAddress(string mac)
    {
        if (string.IsNullOrEmpty(mac) || mac.Length != 12)
            return mac;

        return string.Join("-", Enumerable.Range(0, 6).Select(i => mac.Substring(i * 2, 2)));
    }

    public DtsDiscoveryResult DiscoverDtsHardware(string? interfaceName = null, string? hintIp = null)
    {
        _logger?.LogInformation("Starting DTS hardware discovery via discover_dts.sh (Target Interface: {Interface}, Hint IP: {HintIp})",
            interfaceName ?? "Auto-detect", hintIp ?? "None");

        string[] searchPaths = new[]
        {
            Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Scripts", "discover_dts.sh"),
            Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "discover_dts.sh"),
            "/usr/local/bin/discover_dts.sh"
        };

        string scriptPath = "";
        foreach (var path in searchPaths)
        {
            if (File.Exists(path))
            {
                scriptPath = path;
                break;
            }
        }

        if (string.IsNullOrEmpty(scriptPath))
        {
            string errorMsg = $"Critical: discover_dts.sh not found. Searched in: {string.Join(", ", searchPaths)}";
            _logger?.LogError(errorMsg);
            return new DtsDiscoveryResult { Success = false, Error = errorMsg };
        }

        if (!OperatingSystem.IsWindows())
        {
            try
            {
                // Normalize line endings
                string content = File.ReadAllText(scriptPath);
                if (content.Contains("\r\n"))
                {
                    File.WriteAllText(scriptPath, content.Replace("\r\n", "\n"));
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Failed to normalize line endings for {Path}.", scriptPath);
            }

            RunCommand("sudo", $"chmod +x \"{scriptPath}\"");

            string ifaceArg = string.IsNullOrWhiteSpace(interfaceName) ? "" : $"\"{interfaceName}\"";
            string output = RunCommand("sudo", $"bash \"{scriptPath}\" {ifaceArg}".Trim());

            _logger?.LogInformation("discover_dts.sh output: {Output}", output);

            if (output.StartsWith("SUCCESS|", StringComparison.OrdinalIgnoreCase))
            {
                var parts = output.Split('|');
                return new DtsDiscoveryResult
                {
                    Success = true,
                    IpAddress = parts.Length > 1 ? parts[1].Trim() : "",
                    MacAddress = parts.Length > 2 ? parts[2].Trim() : "",
                    Port3000Open = parts.Length > 3 && parts[3].Trim().Equals("OPEN", StringComparison.OrdinalIgnoreCase),
                    Interface = parts.Length > 4 ? parts[4].Trim() : ""
                };
            }
            else
            {
                var parts = output.Split('|');
                string error = parts.Length > 1 ? parts[1].Trim() : output;
                return new DtsDiscoveryResult { Success = false, Error = error };
            }
        }
        else
        {
            return DiscoverDtsWindows(hintIp);
        }
    }

    [DllImport("iphlpapi.dll", ExactSpelling = true)]
    private static extern int SendARP(int destIp, int srcIp, byte[] macAddr, ref uint physicalAddrLen);

    private static List<string> GetCandidateSubnets(string? hintIp = null)
    {
        var subnets = new List<string>();

        if (!string.IsNullOrWhiteSpace(hintIp) && IPAddress.TryParse(hintIp, out var parsedHint) &&
            parsedHint.AddressFamily == AddressFamily.InterNetwork)
        {
            var b = parsedHint.GetAddressBytes();
            subnets.Add($"{b[0]}.{b[1]}.{b[2]}");
        }

        try
        {
            foreach (var ni in NetworkInterface.GetAllNetworkInterfaces())
            {
                if (ni.OperationalStatus != OperationalStatus.Up || ni.NetworkInterfaceType == NetworkInterfaceType.Loopback)
                {
                    continue;
                }

                var ipProps = ni.GetIPProperties();
                foreach (var unicast in ipProps.UnicastAddresses)
                {
                    if (unicast.Address.AddressFamily == AddressFamily.InterNetwork)
                    {
                        var bytes = unicast.Address.GetAddressBytes();
                        string prefix = $"{bytes[0]}.{bytes[1]}.{bytes[2]}";
                        if (!subnets.Contains(prefix) && !prefix.StartsWith("127.") && !prefix.StartsWith("169.254"))
                        {
                            subnets.Add(prefix);
                        }
                    }
                }
            }
        }
        catch
        {
            // Ignore interface query failure and rely on default subnets
        }

        string[] defaults = new[] { "192.168.53", "192.168.43", "192.168.20", "192.168.24", "192.168.44", "192.168.33", "192.168.0", "192.168.1", "192.168.10", "192.168.100", "192.168.2" };
        foreach (var def in defaults)
        {
            if (!subnets.Contains(def))
            {
                subnets.Add(def);
            }
        }

        return subnets;
    }

    private static bool TryArpProbe(string ipStr, out string macAddress)
    {
        macAddress = string.Empty;
        if (!IPAddress.TryParse(ipStr, out var ip))
        {
            return false;
        }

        byte[] mac = new byte[6];
        uint len = (uint)mac.Length;
        int destIp = BitConverter.ToInt32(ip.GetAddressBytes(), 0);

        if (SendARP(destIp, 0, mac, ref len) == 0 && len == 6)
        {
            macAddress = string.Join("-", mac.Select(b => b.ToString("X2")));
            return true;
        }

        return false;
    }

    private static bool IsPort3000Open(string ipStr, int timeoutMs = 200)
    {
        try
        {
            using var client = new TcpClient();
            var task = client.ConnectAsync(ipStr, 3000);
            return task.Wait(timeoutMs) && client.Connected;
        }
        catch
        {
            return false;
        }
    }

    private static DtsDiscoveryResult? FindDtsPriorityHost(IEnumerable<string> prefixes, string? hintIp = null)
    {
        var priorityHosts = new List<int> { 14, 16, 12, 11, 1, 2, 10, 20, 24, 33, 50, 100, 200 };

        if (!string.IsNullOrWhiteSpace(hintIp) && IPAddress.TryParse(hintIp, out var parsedHint) &&
            parsedHint.AddressFamily == AddressFamily.InterNetwork)
        {
            int lastOctet = parsedHint.GetAddressBytes()[3];
            if (!priorityHosts.Contains(lastOctet))
            {
                priorityHosts.Insert(0, lastOctet);
            }
        }

        foreach (var prefix in prefixes)
        {
            DtsDiscoveryResult? match = null;
            Parallel.ForEach(priorityHosts, (host, state) =>
            {
                if (state.IsStopped) return;
                string ipStr = $"{prefix}.{host}";
                if (TryArpProbe(ipStr, out var mac) && IsPort3000Open(ipStr))
                {
                    match = new DtsDiscoveryResult
                    {
                        Success = true,
                        IpAddress = ipStr,
                        MacAddress = mac,
                        Port3000Open = true,
                        Interface = "Ethernet"
                    };
                    state.Stop();
                }
            });

            if (match != null)
            {
                return match;
            }
        }

        return null;
    }

    private static DtsDiscoveryResult? FindDtsBySweep(IEnumerable<string> prefixes)
    {
        foreach (var prefix in prefixes.Take(2))
        {
            string? foundIp = null;
            string? foundMac = null;

            Parallel.For(1, 255, (host, state) =>
            {
                if (state.IsStopped) return;
                string ipStr = $"{prefix}.{host}";
                if (TryArpProbe(ipStr, out var mac) && IsPort3000Open(ipStr))
                {
                    foundIp = ipStr;
                    foundMac = mac;
                    state.Stop();
                }
            });

            if (foundIp != null && foundMac != null)
            {
                return new DtsDiscoveryResult
                {
                    Success = true,
                    IpAddress = foundIp,
                    MacAddress = foundMac,
                    Port3000Open = true,
                    Interface = "Ethernet"
                };
            }
        }

        return null;
    }

    private static DtsDiscoveryResult? FindArpFallback(IEnumerable<string> prefixes)
    {
        foreach (var prefix in prefixes.Take(2))
        {
            string? foundIp = null;
            string? foundMac = null;

            Parallel.For(1, 255, (host, state) =>
            {
                if (state.IsStopped) return;
                string ipStr = $"{prefix}.{host}";
                if (TryArpProbe(ipStr, out var mac))
                {
                    foundIp = ipStr;
                    foundMac = mac;
                    state.Stop();
                }
            });

            if (foundIp != null && foundMac != null)
            {
                return new DtsDiscoveryResult
                {
                    Success = true,
                    IpAddress = foundIp,
                    MacAddress = foundMac,
                    Port3000Open = false,
                    Interface = "Ethernet"
                };
            }
        }

        return null;
    }

    private DtsDiscoveryResult DiscoverDtsWindows(string? hintIp = null)
    {
        _logger?.LogInformation("Running Windows native ARP discovery for DTS hardware on Ethernet cable (Hint IP: {HintIp})...", hintIp ?? "None");

        try
        {
            var prefixes = GetCandidateSubnets(hintIp);

            // 1. Fast check priority DTS host IPs across candidate subnets
            var result = FindDtsPriorityHost(prefixes, hintIp);
            if (result != null)
            {
                _logger?.LogInformation("Found DTS hardware on priority host: IP={IP}, MAC={MAC}", result.IpAddress, result.MacAddress);
                return result;
            }

            // 2. Parallel sweep for DTS with Port 3000 OPEN
            result = FindDtsBySweep(prefixes);
            if (result != null)
            {
                _logger?.LogInformation("Found DTS hardware via subnet sweep: IP={IP}, MAC={MAC}", result.IpAddress, result.MacAddress);
                return result;
            }

            // 3. Fallback: Any device answering ARP
            result = FindArpFallback(prefixes);
            if (result != null)
            {
                _logger?.LogWarning("Found device responding to ARP, but Port 3000 is CLOSED: IP={IP}, MAC={MAC}", result.IpAddress, result.MacAddress);
                return result;
            }

            return new DtsDiscoveryResult
            {
                Success = false,
                Error = "No DTS hardware responded to ARP on Windows Ethernet cable."
            };
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Windows ARP discovery error");
            return new DtsDiscoveryResult { Success = false, Error = ex.Message };
        }
    }
}

public class DtsDiscoveryResult
{
    public bool Success { get; set; }
    public string IpAddress { get; set; } = string.Empty;
    public string MacAddress { get; set; } = string.Empty;
    public bool Port3000Open { get; set; }
    public string Interface { get; set; } = string.Empty;
    public string Error { get; set; } = string.Empty;
}

public class EthernetInterfaceInfo
{
    public string InterfaceName { get; set; } = string.Empty;
    public string Description { get; set; } = string.Empty;
    public string MacAddress { get; set; } = string.Empty;
    public string IpAddress { get; set; } = string.Empty;
    public string Status { get; set; } = string.Empty;
}