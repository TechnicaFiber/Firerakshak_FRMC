using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Diagnostics;

namespace FireRakshak.FRMC.UpdateAgent
{
    public class UsbUpdateService : BackgroundService
    {
        private readonly ILogger<UsbUpdateService> _logger;
        private readonly UpdateOptions _options;
        private readonly string _agentVersion = "2.0.0";
        private readonly List<string> _sessionLogs = new();
        private readonly HashSet<string> _processedDrives = new();
        private string? _activeOtaRequestId;
        private string? _activeOtaTargetVersion;

        private static readonly HashSet<string> PreservedRootFiles = new(StringComparer.OrdinalIgnoreCase)
        {
            "license.json", "license.sig", "localhost.pfx", "appsettings.json"
        };

        private static readonly HashSet<string> PreservedRootDirs = new(StringComparer.OrdinalIgnoreCase)
        {
            "Config", "Scripts", "Logs", "AuditLogs", "AlarmLogs", "EventHistory"
        };

        private static readonly HashSet<string> ExcludedPackageFiles = new(StringComparer.OrdinalIgnoreCase)
        {
            "license.json", "license.sig", "createdump"
        };

        public UsbUpdateService(ILogger<UsbUpdateService> logger, IOptions<UpdateOptions> options)
        {
            _logger = logger;
            _options = options.Value;

            // Auto-fallback to V1 /opt/frmc if running on an eMMC-only V1 board
            if (OperatingSystem.IsLinux() && !Directory.Exists(_options.InstallPath) && Directory.Exists("/opt/frmc"))
            {
                _options.InstallPath = "/opt/frmc";
                if (_options.BackupPath == "/data/backup")
                    _options.BackupPath = "/opt/frmc_backup";
                if (_options.LocalSecurityLogPath == "/data/var_log/security_audit.log")
                    _options.LocalSecurityLogPath = "/var/log/frmc_security_audit.log";
            }

            if (!string.IsNullOrEmpty(_options.DeviceId))
            {
                _options.UpdateFileName = $"{_options.DeviceId}.zip";
                _options.ForceUpdateFileName = $"{_options.DeviceId}_f.zip";
            }
        }

        private void LogSession(string message, LogLevel level = LogLevel.Information)
        {
            string timestamp = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss");
            string entry = $"[{timestamp}] [{level}] {message}";
            _sessionLogs.Add(entry);
            
            // Still log to system console/journal for the service itself
            switch (level)
            {
                case LogLevel.Information: _logger.LogInformation(message); break;
                case LogLevel.Warning: _logger.LogWarning(message); break;
                case LogLevel.Error: _logger.LogError(message); break;
                case LogLevel.Critical: _logger.LogCritical(message); break;
            }
        }

        private async Task LogCyberSecurityEventAsync(string? drivePath, string message, bool isAuthorized = true)
        {
            try
            {
                string logEntry = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {message}";
                
                // 1. Always log to internal FIFO file
                await LogToInternalSecurityFileAsync(logEntry);

                // 2. Add to session logs for update_status.txt
                LogSession($"Security Event: {message}");

                // 3. Handle USB logging
                if (!string.IsNullOrEmpty(drivePath) && Directory.Exists(drivePath))
                {
                    string securityFilePath = Path.Combine(drivePath, "Cyber security.txt");
                    
                    if (isAuthorized)
                    {
                        string header = await GetJsonHeaderAsync("CyberSecurity") + Environment.NewLine + Environment.NewLine;
                        
                        // For authorized USB, copy all internal logs
                        if (File.Exists(_options.LocalSecurityLogPath))
                        {
                            await File.WriteAllTextAsync(securityFilePath, header);
                            using (var sourceStream = new FileStream(_options.LocalSecurityLogPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
                            using (var destStream = new FileStream(securityFilePath, FileMode.Append, FileAccess.Write))
                            {
                                await sourceStream.CopyToAsync(destStream);
                            }
                        }
                        else
                        {
                            if (!File.Exists(securityFilePath))
                            {
                                await File.WriteAllTextAsync(securityFilePath, header + logEntry + Environment.NewLine);
                            }
                            else
                            {
                                await File.AppendAllTextAsync(securityFilePath, logEntry + Environment.NewLine);
                            }
                        }
                    }
                    else
                    {
                        // For unauthorized USB, only log the failure message
                        string failureMsg = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] Update failed: Unauthorized pendrive detected (Access Denied){Environment.NewLine}";
                        await File.AppendAllTextAsync(securityFilePath, failureMsg);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Failed to process cyber security event: {Message}", ex.Message);
            }
        }

        private async Task LogToInternalSecurityFileAsync(string entry)
        {
            try
            {
                var logPath = _options.LocalSecurityLogPath;
                var dir = Path.GetDirectoryName(logPath);
                if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);

                // Append the entry directly to the file (much more efficient than reading/writing everything)
                await File.AppendAllTextAsync(logPath, entry + Environment.NewLine);

                // Check size and prune if it exceeds 200MB
                var fileInfo = new FileInfo(logPath);
                const long maxSize = 200L * 1024 * 1024; // 200 MB

                if (fileInfo.Length > maxSize)
                {
                    // Keep the last 150MB of the file to avoid pruning on every write
                    const long keepSize = 150L * 1024 * 1024;
                    var tempFile = logPath + ".tmp";

                    using (var fs = new FileStream(logPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
                    {
                        if (fs.Length > keepSize)
                        {
                            fs.Seek(-keepSize, SeekOrigin.End);
                            
                            using (var reader = new StreamReader(fs))
                            {
                                // Skip the first partial line
                                await reader.ReadLineAsync();
                                
                                using (var writer = new StreamWriter(tempFile))
                                {
                                    string? line;
                                    while ((line = await reader.ReadLineAsync()) != null)
                                    {
                                        await writer.WriteLineAsync(line);
                                    }
                                }
                            }
                        }
                    }

                    if (File.Exists(tempFile))
                    {
                        File.Move(tempFile, logPath, overwrite: true);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to write to internal security log");
            }
        }

        private async Task<string> GetJsonHeaderAsync(string type)
        {
            string version = await GetSoftwareVersionAsync(Path.Combine(_options.InstallPath, _options.ConfigFileName));
            // If version is 0.0.0 (file not found), we can use a default or the agent version
            if (version == "0.0.0") version = "1.4.2"; 

            var data = new
            {
                device_id = _options.DeviceId ?? "DEV00123",
                type = type,
                frmc_version = version,
                createdat = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ")
            };
            return JsonSerializer.Serialize(data, new JsonSerializerOptions { WriteIndented = true });
        }

        private async Task DumpLogsAsync(string? drivePath, bool isAuthorized = true)
        {
            if (string.IsNullOrEmpty(drivePath) || !Directory.Exists(drivePath))
                return;

            try
            {
                string statusFilePath = Path.Combine(drivePath, "update_status.txt");
                _logger.LogInformation("Saving session logs to USB: {Path}", statusFilePath);
                
                StringBuilder sb = new StringBuilder();
                if (isAuthorized)
                {
                    sb.AppendLine(await GetJsonHeaderAsync("UpdateStatus"));
                    sb.AppendLine();
                }
                
                sb.AppendLine($"=== FRMC Update Progress Milestone Key (Report Generated: {DateTime.Now:yyyy-MM-dd HH:mm:ss}) ===");
                sb.AppendLine("0%   - Update Started");
                sb.AppendLine("5%   - Copying package to IPC");
                sb.AppendLine("10%  - Validating update package");
                sb.AppendLine("15%  - Stopping service");
                sb.AppendLine("20%  - Creating backup");
                sb.AppendLine("25%  - Starting Extraction");
                sb.AppendLine("25%-80% - Extraction Progress (Calculated)");
                sb.AppendLine("85%  - Setting permissions");
                sb.AppendLine("90%  - Restarting service");
                sb.AppendLine("95%  - Running Built-In Tests (BIT)");
                sb.AppendLine("===========================================");
                sb.AppendLine();
                sb.AppendLine("=== SESSION PROGRESS LOGS ===");

                if (!isAuthorized)
                {
                    sb.AppendLine("[ACCESS DENIED] Detailed session logs are restricted to authorized devices.");
                    sb.AppendLine($"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] Unauthorized access attempt detected.");
                }
                else
                {
                    foreach (var log in _sessionLogs)
                    {
                        sb.AppendLine(log);
                    }
                }

                await File.WriteAllTextAsync(statusFilePath, sb.ToString());
                _logger.LogInformation("Successfully saved session logs to {Path}", statusFilePath);
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Failed to copy logs to USB: {Message}", ex.Message);
            }
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("FRMC Firmware Update Agent v{Version} started", _agentVersion);
            _logger.LogInformation("Monitoring {MountRoot} and OTA staging {OtaPath} for update file: {FileName}",
                _options.MountRoot, _options.OtaStagingPath, _options.UpdateFileName);

            EnsureOtaStagingDirectory();

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await CheckForOtaUpdatesAsync(stoppingToken);
                    await CheckForUpdatesAsync(stoppingToken);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error during update check cycle");
                }

                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        private void EnsureOtaStagingDirectory()
        {
            try
            {
                if (string.IsNullOrWhiteSpace(_options.OtaStagingPath))
                    return;

                Directory.CreateDirectory(_options.OtaStagingPath);
                if (OperatingSystem.IsLinux())
                {
                    File.SetUnixFileMode(_options.OtaStagingPath,
                        UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
                        UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
                        UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Unable to initialize OTA staging directory {Path}", _options.OtaStagingPath);
            }
        }

        private async Task CheckForOtaUpdatesAsync(CancellationToken stoppingToken)
        {
            if (string.IsNullOrWhiteSpace(_options.OtaStagingPath) || !Directory.Exists(_options.OtaStagingPath))
                return;

            string triggerPath = Path.Combine(_options.OtaStagingPath, "trigger.json");
            if (!File.Exists(triggerPath))
                return;

            string? requestId = null;
            string? packagePath = null;
            string? fileName = null;

            try
            {
                string triggerJson = await File.ReadAllTextAsync(triggerPath, stoppingToken);
                using var doc = JsonDocument.Parse(triggerJson);
                var root = doc.RootElement;

                requestId = root.TryGetProperty("RequestId", out var reqProp) ? reqProp.GetString() : Guid.NewGuid().ToString("N");
                fileName = root.TryGetProperty("FileName", out var fnProp) ? fnProp.GetString() : null;
                string? stagedFile = root.TryGetProperty("StagedFile", out var sfProp) ? sfProp.GetString() : null;

                // Consume trigger immediately so it cannot re-run on loop or restart
                try { File.Delete(triggerPath); } catch { }

                if (string.IsNullOrWhiteSpace(fileName) || string.IsNullOrWhiteSpace(stagedFile))
                {
                    await WriteOtaStatusAsync("Failed", "Invalid OTA trigger metadata.", 100, null, false, requestId);
                    return;
                }

                packagePath = Path.Combine(_options.OtaStagingPath, Path.GetFileName(stagedFile));
                if (!File.Exists(packagePath))
                {
                    await WriteOtaStatusAsync("Failed", $"Staged update file '{stagedFile}' not found.", 100, null, false, requestId);
                    return;
                }

                bool isRegularMatch = fileName.Equals(_options.UpdateFileName, StringComparison.OrdinalIgnoreCase);
                bool isForceMatch = fileName.Equals(_options.ForceUpdateFileName, StringComparison.OrdinalIgnoreCase);
                if (!isRegularMatch && !isForceMatch)
                {
                    string err = $"Device ID mismatch: expected '{_options.UpdateFileName}' or '{_options.ForceUpdateFileName}', got '{fileName}'.";
                    _logger.LogWarning("OTA Update rejected: {Error}", err);
                    await LogCyberSecurityEventAsync(null, $"OTA Update rejected: {err}");
                    await WriteOtaStatusAsync("Failed", err, 100, null, false, requestId);
                    return;
                }

                _logger.LogInformation("OTA update trigger detected (RequestId={RequestId}, File={File}, Force={Force})",
                    requestId, fileName, isForceMatch);

                await LogCyberSecurityEventAsync(null, $"FRCM OTA update started (RequestId: {requestId}, Package: {fileName}, Force: {isForceMatch})");
                _activeOtaRequestId = requestId;
                _activeOtaTargetVersion = GetSoftwareVersionFromZip(packagePath, _options.ConfigFileName);

                await PerformUpdateAsync(null, packagePath, isForceMatch, stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed processing OTA update trigger");
                await WriteOtaStatusAsync("Failed", $"OTA trigger error: {ex.Message}", 100, null, false, requestId);
            }
            finally
            {
                _activeOtaRequestId = null;
                _activeOtaTargetVersion = null;
                if (!string.IsNullOrEmpty(packagePath))
                {
                    try { if (File.Exists(packagePath)) File.Delete(packagePath); } catch { }
                }
            }
        }

        private async Task WriteOtaStatusAsync(string state, string message, int? percentage, string? version, bool? success, string? requestId)
        {
            if (string.IsNullOrWhiteSpace(_options.OtaStatusPath))
                return;

            try
            {
                EnsureOtaStagingDirectory();
                var payload = new
                {
                    RequestId = requestId ?? string.Empty,
                    State = state,
                    Message = message,
                    Progress = percentage ?? 0,
                    Version = version ?? string.Empty,
                    Success = success,
                    UpdatedAtUtc = DateTime.UtcNow.ToString("O")
                };

                string tmpPath = _options.OtaStatusPath + ".tmp";
                string json = JsonSerializer.Serialize(payload, new JsonSerializerOptions { WriteIndented = true });
                await File.WriteAllTextAsync(tmpPath, json);
                if (OperatingSystem.IsLinux())
                {
                    File.SetUnixFileMode(tmpPath,
                        UnixFileMode.UserRead | UnixFileMode.UserWrite |
                        UnixFileMode.GroupRead | UnixFileMode.OtherRead);
                }
                File.Move(tmpPath, _options.OtaStatusPath, overwrite: true);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to write OTA status file {Path}", _options.OtaStatusPath);
            }
        }

        private async Task CheckForUpdatesAsync(CancellationToken stoppingToken)
        {
            if (!Directory.Exists(_options.MountRoot))
            {
                return;
            }

            var mountDirs = Directory.GetDirectories(_options.MountRoot).ToList();
            
            // Cleanup state: Remove drives from memory that are no longer physically present
            _processedDrives.RemoveWhere(drive => !mountDirs.Contains(drive));

            foreach (var drivePath in mountDirs)
            {
                // If we already processed this specific drive in this session, skip it
                if (_processedDrives.Contains(drivePath))
                {
                    continue;
                }

                _logger.LogDebug("Scanning mount directory: {Path}", drivePath);
                
                // Search for any zip files to check for Device ID matching
                List<string> allZipFiles = new();
                try
                {
                    allZipFiles = Directory.EnumerateFiles(drivePath, "*.zip", SearchOption.AllDirectories).ToList();
                }
                catch (Exception ex)
                {
                    _logger.LogWarning("Failed to scan directory {Path}: {Message}", drivePath, ex.Message);
                    continue;
                }

                if (!allZipFiles.Any()) continue;

                // Identify matching files for this specific device
                var regularFiles = allZipFiles.Where(f => Path.GetFileName(f).Equals(_options.UpdateFileName, StringComparison.OrdinalIgnoreCase)).ToList();
                var forceFiles = allZipFiles.Where(f => Path.GetFileName(f).Equals(_options.ForceUpdateFileName, StringComparison.OrdinalIgnoreCase)).ToList();

                // Prioritize force update if both exist
                string? updateFilePath = forceFiles.FirstOrDefault() ?? regularFiles.FirstOrDefault();
                bool isForceUpdate = forceFiles.Any();
                string serialId = await GetUsbSerialIdAsync(drivePath);

                if (updateFilePath != null)
                {
                    // PERSISTENCE CHECK: If we restarted, check the USB for a terminal status to avoid loops
                    string statusFilePath = Path.Combine(drivePath, "update_status.txt");
                    if (File.Exists(statusFilePath))
                    {
                        string statusContent = await File.ReadAllTextAsync(statusFilePath);
                        string packageVersion = GetSoftwareVersionFromZip(updateFilePath, _options.ConfigFileName);
                        
                        bool hasTerminalStatus = statusContent.Contains("Update Successful") || 
                                               statusContent.Contains("Update Failed") || 
                                               statusContent.Contains("Rollback Successful") ||
                                               statusContent.Contains("Rollback Failed");

                        if (hasTerminalStatus && statusContent.Contains($"\"frmc_version\": \"{packageVersion}\""))
                        {
                            _logger.LogInformation("Update already attempted for version {Version} on this USB (Terminal status found). Skipping to avoid loop.", packageVersion);
                            _processedDrives.Add(drivePath);
                            continue;
                        }
                    }

                    _logger.LogInformation("Found matching update file at {FilePath} (Force: {IsForce}). USB Serial ID: {SerialId}", updateFilePath, isForceUpdate, serialId);

                    if (_options.AuthorizedUsbSerialIds != null && _options.AuthorizedUsbSerialIds.Any(id => id.Trim().Equals(serialId.Trim(), StringComparison.OrdinalIgnoreCase)))
                    {
                        _logger.LogInformation("Authorized USB detected. Proceeding with update.");
                        await LogCyberSecurityEventAsync(drivePath, $"Authorized USB detected (Serial ID: {serialId}, Device ID Match: OK, Force: {isForceUpdate})");
                        await PerformUpdateAsync(drivePath, updateFilePath, isForceUpdate, stoppingToken);
                        
                        _logger.LogInformation("Update cycle completed for {Path}. Please remove USB.", updateFilePath);
                        
                        // Mark this drive as processed so we don't loop
                        _processedDrives.Add(drivePath);
                    }
                    else
                    {
                        _logger.LogWarning("Unauthorized USB detected (Serial: {SerialId}). Update skipped for {Path}.", serialId, updateFilePath);
                        await LogCyberSecurityEventAsync(drivePath, $"Unauthorized USB detected (Serial ID: {serialId})", false);
                        await ReportProgressAsync(drivePath, "Error: Unauthorized USB Device (Update Refused)");
                        
                        // Mark as processed so we don't spam logs
                        _processedDrives.Add(drivePath);
                    }
                }
                else
                {
                    // Zips found but none match DeviceID
                    _logger.LogWarning("USB drive at {Path} contains zip files, but none match Device ID '{DeviceId}'.", drivePath, _options.DeviceId);
                    
                    if (_options.AuthorizedUsbSerialIds != null && _options.AuthorizedUsbSerialIds.Any(id => id.Trim().Equals(serialId.Trim(), StringComparison.OrdinalIgnoreCase)))
                    {
                        string foundFiles = string.Join(", ", allZipFiles.Select(Path.GetFileName));
                        await LogCyberSecurityEventAsync(drivePath, $"Authorized USB detected but Device ID Mismatch. Expected: {_options.UpdateFileName}, Found: {foundFiles}");
                        await ReportProgressAsync(drivePath, $"Error: Device ID Mismatch (Expected {_options.DeviceId})");
                    }
                    else
                    {
                        await LogCyberSecurityEventAsync(drivePath, $"Unauthorized USB detected and Device ID Mismatch (Serial: {serialId})", false);
                        await ReportProgressAsync(drivePath, "Error: Unauthorized Device & ID Mismatch");
                    }
                    
                    // Mark as processed so we don't spam logs
                    _processedDrives.Add(drivePath);
                }
            }
        }

        private async Task<string> GetUsbSerialIdAsync(string drivePath)
        {
            try
            {
                // Use double quotes around drivePath to handle spaces
                var findmntPsi = new ProcessStartInfo
                {
                    FileName = "findmnt",
                    Arguments = $"-no SOURCE \"{drivePath}\"",
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true
                };

                using var findmntProcess = Process.Start(findmntPsi);
                if (findmntProcess == null) return "UNKNOWN_PROCESS_FAIL";
                
                string deviceSource = (await findmntProcess.StandardOutput.ReadToEndAsync()).Trim();
                string findmntError = await findmntProcess.StandardError.ReadToEndAsync();
                await findmntProcess.WaitForExitAsync();

                if (string.IsNullOrEmpty(deviceSource)) 
                {
                    _logger.LogWarning("findmnt failed for {Path}. Error: {Error}", drivePath, findmntError);
                    return "DEVICE_NOT_FOUND";
                }

                // Get the SERIAL ID for the device. 
                // We use -no SERIAL and -d (nodeps) which helps in getting the serial 
                // of the parent device if deviceSource is a partition.
                var lsblkPsi = new ProcessStartInfo
                {
                    FileName = "lsblk",
                    Arguments = $"-no SERIAL -d \"{deviceSource}\"",
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true
                };

                using var lsblkProcess = Process.Start(lsblkPsi);
                if (lsblkProcess == null) return "UNKNOWN_LSBLK_FAIL";
                
                string serialId = (await lsblkProcess.StandardOutput.ReadToEndAsync()).Trim();
                
                // Fallback: If still empty, try to get the serial of the parent disk manually
                if (string.IsNullOrEmpty(serialId))
                {
                    // If device is /dev/sdb1, this tries to get serial for /dev/sdb
                    string parentDevice = System.Text.RegularExpressions.Regex.Replace(deviceSource, @"\d+$", "");
                    if (parentDevice != deviceSource)
                    {
                        var lsblkParentPsi = new ProcessStartInfo
                        {
                            FileName = "lsblk",
                            Arguments = $"-no SERIAL -d \"{parentDevice}\"",
                            RedirectStandardOutput = true,
                            UseShellExecute = false,
                            CreateNoWindow = true
                        };
                        using var lsblkParentProcess = Process.Start(lsblkParentPsi);
                        if (lsblkParentProcess != null)
                        {
                            serialId = (await lsblkParentProcess.StandardOutput.ReadToEndAsync()).Trim();
                        }
                    }
                }

                if (string.IsNullOrEmpty(serialId))
                {
                    return "SERIAL_NOT_FOUND";
                }

                return serialId;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Failed to retrieve USB Serial ID for {Path}: {Message}", drivePath, ex.Message);
                return "ERROR_EXC";
            }
        }

        private async Task ReportProgressAsync(string? drivePath, string status, int? percentage = null)
        {
            string message = percentage.HasValue ? $"{status} - {percentage}%" : status;
            LogSession($"Update Progress: {message}");

            if (!string.IsNullOrEmpty(_activeOtaRequestId))
            {
                bool? success = null;
                string state = "InProgress";
                if (status.StartsWith("Update Successful", StringComparison.OrdinalIgnoreCase))
                {
                    state = "Completed";
                    success = true;
                    percentage ??= 100;
                }
                else if (status.StartsWith("Update rejected", StringComparison.OrdinalIgnoreCase) ||
                         status.StartsWith("Update Failed", StringComparison.OrdinalIgnoreCase) ||
                         status.StartsWith("Rollback", StringComparison.OrdinalIgnoreCase) ||
                         status.StartsWith("Critical Error", StringComparison.OrdinalIgnoreCase))
                {
                    bool isTerminalFailure =
                        status.StartsWith("Update rejected", StringComparison.OrdinalIgnoreCase) ||
                        status.StartsWith("Rollback Successful", StringComparison.OrdinalIgnoreCase) ||
                        status.StartsWith("Rollback Failed", StringComparison.OrdinalIgnoreCase) ||
                        status.StartsWith("Rollback Error", StringComparison.OrdinalIgnoreCase) ||
                        status.StartsWith("Critical Error", StringComparison.OrdinalIgnoreCase);

                    state = isTerminalFailure ? "Failed" : "InProgress";
                    if (isTerminalFailure)
                    {
                        success = false;
                        percentage = 100;
                    }
                }

                await WriteOtaStatusAsync(state, status, percentage, _activeOtaTargetVersion, success, _activeOtaRequestId);
            }
        }

        private async Task PerformUpdateAsync(string? drivePath, string packagePath, bool isForceUpdate, CancellationToken stoppingToken)
        {
            string backupDir = string.Empty;
            string stageDir = Path.Combine(_options.TempPath, "stage");
            string tempZipPath = Path.Combine(_options.TempPath, Path.GetFileName(packagePath));

            _sessionLogs.Clear();
            LogSession($"--- New Update Session Started (Force: {isForceUpdate}) ---");

            try
            {
                await ReportProgressAsync(drivePath, "Update Started", 0);

                // 1. Copy zip into volatile RAM (/dev/shm/frmc_update)
                await ReportProgressAsync(drivePath, "Copying package to IPC", 5);
                Directory.CreateDirectory(_options.TempPath);
                File.Copy(packagePath, tempZipPath, true);

                // 2. Version Check
                await ReportProgressAsync(drivePath, "Validating update package", 10);
                if (isForceUpdate)
                {
                    _logger.LogInformation("Forced update detected. Skipping version verification.");
                    await LogCyberSecurityEventAsync(drivePath, "Forced update detected. Version verification skipped.");
                }
                else
                {
                    string currentVersion = await GetSoftwareVersionAsync(Path.Combine(_options.InstallPath, _options.ConfigFileName));
                    string newVersion = GetSoftwareVersionFromZip(tempZipPath, _options.ConfigFileName);

                    _logger.LogInformation("Version Check - Installed: {Current}, Package: {New}", currentVersion, newVersion);

                    if (!IsNewerVersion(currentVersion, newVersion))
                    {
                        string msg = $"Update rejected: Current version ({currentVersion}) is newer or equal to package version ({newVersion})";
                        _logger.LogWarning(msg);
                        await LogCyberSecurityEventAsync(drivePath, $"FRMC Health Status: {msg}");
                        await ReportProgressAsync(drivePath, msg);
                        return;
                    }

                    _logger.LogInformation("Version verification successful ({New} > {Current}). Proceeding with update.", newVersion, currentVersion);
                    await LogCyberSecurityEventAsync(drivePath, $"Version verification successful: {newVersion} > {currentVersion}");
                }

                // 3. Stage & Cryptographically Verify in volatile RAM BEFORE stopping frmc.service
                await ReportProgressAsync(drivePath, "Verifying signature & encrypting package", 12);
                await StageAndVerifyEncryptedPackageAsync(tempZipPath, stageDir, stoppingToken);
                await LogCyberSecurityEventAsync(drivePath, "Package RSA signature verified and hardware AES-256 encrypted");

                // 4. Stop Main Service
                await ReportProgressAsync(drivePath, "Stopping service", 15);
                await ControlMainServiceAsync("stop", true);
                await LogCyberSecurityEventAsync(drivePath, "FRMC Health Status: FRMC stopped");

                // 5. Backup Current Version
                if (Directory.Exists(_options.InstallPath))
                {
                    CleanupOldBackups();

                    string timestamp = DateTime.Now.ToString("yyyyMMddHHmmss");
                    backupDir = Path.Combine(_options.BackupPath, timestamp);
                    await ReportProgressAsync(drivePath, "Creating backup", 20);

                    Directory.CreateDirectory(_options.BackupPath);
                    await RunProcessAsync("cp", new[] { "-ra", _options.InstallPath, backupDir }, true);

                    if (!Directory.Exists(backupDir) || !Directory.EnumerateFileSystemEntries(backupDir).Any())
                    {
                        throw new Exception($"Backup failed: Directory '{backupDir}' is empty or does not exist.");
                    }

                    _logger.LogInformation("Backup verified successfully at {Path}", backupDir);
                    CleanInstallDirForUpdate(_options.InstallPath);
                }

                // 6. Deploy verified staged files into encrypted InstallPath (never touching license.*)
                await ReportProgressAsync(drivePath, "Deploying verified package", 45);
                Directory.CreateDirectory(_options.InstallPath);
                await DeployStagedFilesAsync(stageDir, backupDir);
                await ReportProgressAsync(drivePath, "Deploying verified package", 80);

                // 7. Apply Permissions
                await ReportProgressAsync(drivePath, "Setting permissions", 85);
                await ApplyPermissionsAsync();

                // 8. Restart Service
                await ReportProgressAsync(drivePath, "Restarting service", 90);
                await ControlMainServiceAsync("start", true);
                await LogCyberSecurityEventAsync(drivePath, "FRMC Health Status: FRMC running");

                // 9. Run Built-In Tests (BIT)
                await ReportProgressAsync(drivePath, "Running Built-In Tests", 95);
                bool bitSuccess = await RunBuiltInTestsAsync(drivePath, stoppingToken);

                if (bitSuccess)
                {
                    string currentVersion = await GetSoftwareVersionAsync(Path.Combine(_options.InstallPath, _options.ConfigFileName));
                    _activeOtaTargetVersion = currentVersion;
                    await ReportProgressAsync(drivePath, "Update Successful", 100);
                    await LogCyberSecurityEventAsync(drivePath, $"FRMC Health Status: Update done (Version: {currentVersion})");
                }
                else
                {
                    _logger.LogWarning("BIT FAILED for newly updated version. Triggering rollback...");
                    await LogCyberSecurityEventAsync(drivePath, "FRMC Health Status: Update failed (BIT Failure)");
                    await RollbackAsync(drivePath, backupDir, stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Firmware update FAILED: {Message}", ex.Message);
                await ReportProgressAsync(drivePath, $"Update Failed: {ex.Message}");
                await LogCyberSecurityEventAsync(drivePath, $"FRMC Health Status: Update failed ({ex.Message})");

                if (!string.IsNullOrEmpty(backupDir) && Directory.Exists(backupDir))
                {
                    _logger.LogInformation("Attempting rollback due to exception during update...");
                    await RollbackAsync(drivePath, backupDir, stoppingToken);
                }
                else
                {
                    _logger.LogWarning("No backup available for rollback. Attempting to start service anyway.");
                    await ControlMainServiceAsync("start", false);
                    await LogCyberSecurityEventAsync(drivePath, "FRMC Health Status: FRMC running (Emergency Restart)");
                    if (!string.IsNullOrEmpty(_activeOtaRequestId))
                    {
                        await WriteOtaStatusAsync("Failed", $"Update failed: {ex.Message}", 100, null, false, _activeOtaRequestId);
                    }
                }
            }
            finally
            {
                SafeDeleteDirectory(stageDir);
                try { if (File.Exists(tempZipPath)) File.Delete(tempZipPath); } catch { }
                await DumpLogsAsync(drivePath);
            }
        }

        private async Task StageAndVerifyEncryptedPackageAsync(string zipPath, string stageDir, CancellationToken stoppingToken)
        {
            SafeDeleteDirectory(stageDir);
            Directory.CreateDirectory(stageDir);

            string stageFullRoot = Path.GetFullPath(stageDir);
            using (ZipArchive archive = ZipFile.OpenRead(zipPath))
            {
                if (archive.Entries.Count == 0)
                    throw new Exception("Update package is empty.");

                foreach (ZipArchiveEntry entry in archive.Entries)
                {
                    if (ShouldSkipPackageEntry(entry.FullName))
                        continue;

                    string destinationPath = Path.GetFullPath(Path.Combine(stageDir, entry.FullName));
                    if (!destinationPath.StartsWith(stageFullRoot, StringComparison.Ordinal))
                        continue;

                    if (entry.FullName.EndsWith("/") || entry.FullName.EndsWith("\\"))
                    {
                        Directory.CreateDirectory(destinationPath);
                    }
                    else
                    {
                        var parentDir = Path.GetDirectoryName(destinationPath);
                        if (parentDir != null) Directory.CreateDirectory(parentDir);
                        entry.ExtractToFile(destinationPath, true);
                    }
                }
            }

            string sigPath = Path.Combine(stageDir, $"{_options.HostExecutableName}.sig");
            string pkgPath = Path.Combine(stageDir, $"{_options.HostExecutableName}.pkg");
            string encPath = Path.Combine(stageDir, $"{_options.HostExecutableName}.enc");
            string ramPlainPath = Path.Combine(stageDir, _options.HostExecutableName);

            if (!File.Exists(sigPath))
                throw new InvalidOperationException($"Security failure: missing '{_options.HostExecutableName}.sig' in update package.");
            if (!File.Exists(pkgPath) && !File.Exists(encPath))
                throw new InvalidOperationException($"Security failure: missing '{_options.HostExecutableName}.pkg' (or '.enc') in update package.");
            if (!File.Exists(_options.PublicKeyPath))
                throw new FileNotFoundException($"Public verification key not found at {_options.PublicKeyPath}");

            string boardKey = await DeriveBoardAesKeyAsync(stoppingToken);

            try
            {
                // Decrypt strictly inside /dev/shm staging for RSA signature verification
                if (File.Exists(pkgPath))
                {
                    await RunProcessAsync("openssl", new[]
                    {
                        "enc", "-d", "-aes-256-cbc", "-pbkdf2",
                        "-in", pkgPath, "-out", ramPlainPath,
                        "-pass", $"pass:{_options.PackageTransportKey}"
                    }, true);
                }
                else
                {
                    await RunProcessAsync("openssl", new[]
                    {
                        "enc", "-d", "-aes-256-cbc", "-pbkdf2",
                        "-in", encPath, "-out", ramPlainPath,
                        "-pass", $"pass:{boardKey}"
                    }, true);
                }

                // Verify RSA-2048 signature against company public key
                await RunProcessAsync("openssl", new[]
                {
                    "dgst", "-sha256", "-verify", _options.PublicKeyPath,
                    "-signature", sigPath, ramPlainPath
                }, true);

                // Re-encrypt with this board's hardware-bound CPU serial key if universal .pkg was supplied
                if (File.Exists(pkgPath))
                {
                    await RunProcessAsync("openssl", new[]
                    {
                        "enc", "-aes-256-cbc", "-salt", "-pbkdf2",
                        "-in", ramPlainPath, "-out", encPath,
                        "-pass", $"pass:{boardKey}"
                    }, true);
                    File.Delete(pkgPath);
                }
            }
            finally
            {
                try { if (File.Exists(ramPlainPath)) File.Delete(ramPlainPath); } catch { }
            }
        }

        private bool ShouldSkipPackageEntry(string entryFullName)
        {
            string normalized = entryFullName.Replace('\\', '/').TrimStart('/');
            if (string.IsNullOrWhiteSpace(normalized))
                return true;

            string fileName = Path.GetFileName(normalized);
            if (string.Equals(fileName, _options.HostExecutableName, StringComparison.OrdinalIgnoreCase) ||
                ExcludedPackageFiles.Contains(fileName) ||
                fileName.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            string firstSegment = normalized.Split('/')[0];
            return firstSegment.Equals("AuditLogs", StringComparison.OrdinalIgnoreCase) ||
                   firstSegment.Equals("EventHistory", StringComparison.OrdinalIgnoreCase) ||
                   firstSegment.Equals("AlarmLogs", StringComparison.OrdinalIgnoreCase) ||
                   firstSegment.Equals("Logs", StringComparison.OrdinalIgnoreCase);
        }

        private async Task<string> DeriveBoardAesKeyAsync(CancellationToken stoppingToken)
        {
            string cpuInfo = await File.ReadAllTextAsync("/proc/cpuinfo", stoppingToken);
            var match = Regex.Match(cpuInfo, @"^Serial\s*:\s*(\S+)", RegexOptions.Multiline);
            if (!match.Success)
                throw new InvalidOperationException("Failed to read Broadcom CPU serial from /proc/cpuinfo.");

            string serial = match.Groups[1].Value.Trim();
            byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{serial}_{_options.EncryptionSalt}"));
            return Convert.ToHexString(hash).ToLowerInvariant();
        }

        private void CleanupOldBackups()
        {
            if (!Directory.Exists(_options.BackupPath))
                return;

            foreach (var oldDir in Directory.GetDirectories(_options.BackupPath))
            {
                try
                {
                    _logger.LogInformation("Removing old backup: {Path}", oldDir);
                    Directory.Delete(oldDir, true);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning("Failed to remove old backup {Path}: {Message}", oldDir, ex.Message);
                }
            }
        }

        private void CleanInstallDirForUpdate(string installPath)
        {
            _logger.LogInformation("Cleaning runtime binaries in {Path} (preserving license & configs)", installPath);
            var dirInfo = new DirectoryInfo(installPath);
            foreach (var file in dirInfo.GetFiles())
            {
                if (!PreservedRootFiles.Contains(file.Name))
                    file.Delete();
            }
            foreach (var dir in dirInfo.GetDirectories())
            {
                if (!PreservedRootDirs.Contains(dir.Name))
                    dir.Delete(true);
            }
        }

        private async Task DeployStagedFilesAsync(string stageDir, string backupDir)
        {
            // Copy directories (e.g. Config, Scripts) while keeping existing Config files if absent in package
            foreach (var subDir in Directory.GetDirectories(stageDir, "*", SearchOption.AllDirectories))
            {
                string rel = Path.GetRelativePath(stageDir, subDir);
                Directory.CreateDirectory(Path.Combine(_options.InstallPath, rel));
            }

            foreach (var srcFile in Directory.GetFiles(stageDir, "*", SearchOption.AllDirectories))
            {
                string rel = Path.GetRelativePath(stageDir, srcFile);
                if (string.Equals(rel, "appsettings.json", StringComparison.OrdinalIgnoreCase))
                    continue;

                string destFile = Path.Combine(_options.InstallPath, rel);
                var destParent = Path.GetDirectoryName(destFile);
                if (destParent != null) Directory.CreateDirectory(destParent);
                File.Copy(srcFile, destFile, true);
            }

            // Merge or preserve appsettings.json safely (never revert /dev/ttyUSB0 to COM*)
            string stagedAppSettings = Path.Combine(stageDir, "appsettings.json");
            string targetAppSettings = Path.Combine(_options.InstallPath, "appsettings.json");
            string backupAppSettings = string.IsNullOrEmpty(backupDir) ? string.Empty : Path.Combine(backupDir, "appsettings.json");

            if (File.Exists(stagedAppSettings))
            {
                if (File.Exists(backupAppSettings))
                {
                    await MergeAppSettingsAsync(backupAppSettings, stagedAppSettings, targetAppSettings);
                }
                else
                {
                    File.Copy(stagedAppSettings, targetAppSettings, true);
                }
            }

            if (File.Exists(targetAppSettings))
            {
                string content = await File.ReadAllTextAsync(targetAppSettings);
                string normalized = Regex.Replace(
                    content,
                    @"""PortName""\s*:\s*""COM[^""]*""",
                    @"""PortName"": ""/dev/ttyUSB0""",
                    RegexOptions.IgnoreCase);
                if (!string.Equals(content, normalized, StringComparison.Ordinal))
                    await File.WriteAllTextAsync(targetAppSettings, normalized);
            }
        }

        private async Task MergeAppSettingsAsync(string oldConfigPath, string newConfigPath, string destConfigPath)
        {
            try
            {
                var oldJson = JsonNode.Parse(await File.ReadAllTextAsync(oldConfigPath))?.AsObject();
                var newJson = JsonNode.Parse(await File.ReadAllTextAsync(newConfigPath))?.AsObject();

                if (oldJson != null && newJson != null)
                {
                    if (oldJson.TryGetPropertyValue("Dts", out var dtsNode)) newJson["Dts"] = dtsNode?.DeepClone();
                    if (oldJson.TryGetPropertyValue("RS232", out var rs232Node)) newJson["RS232"] = rs232Node?.DeepClone();
                    await File.WriteAllTextAsync(destConfigPath, newJson.ToJsonString(new JsonSerializerOptions { WriteIndented = true }));
                    _logger.LogInformation("Selectively merged Dts/RS232 configuration into updated appsettings.json.");
                    return;
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to merge appsettings.json; preserving backup copy.");
            }
            File.Copy(oldConfigPath, destConfigPath, true);
        }

        private async Task RollbackAsync(string? drivePath, string backupDir, CancellationToken stoppingToken)
        {
            try
            {
                await ReportProgressAsync(drivePath, "Rollback Triggered", null);
                _logger.LogWarning("Rolling back to backup version: {BackupDir}", backupDir);

                if (string.IsNullOrEmpty(backupDir) || !Directory.Exists(backupDir))
                {
                    _logger.LogError("Rollback failed: Backup directory not found.");
                    await ReportProgressAsync(drivePath, "Rollback Failed: No Backup Available");
                    return;
                }

                await ControlMainServiceAsync("stop", false);
                string currentVersion = await GetSoftwareVersionAsync(Path.Combine(_options.InstallPath, _options.ConfigFileName));
                await LogCyberSecurityEventAsync(drivePath, $"FRMC Health Status: FRMC stopped (Rollback from Version: {currentVersion})");

                _logger.LogInformation("Cleaning installation directory for rollback: {Path}", _options.InstallPath);
                if (Directory.Exists(_options.InstallPath))
                {
                    var dirInfo = new DirectoryInfo(_options.InstallPath);
                    foreach (var file in dirInfo.GetFiles()) file.Delete();
                    foreach (var dir in dirInfo.GetDirectories()) dir.Delete(true);
                }
                else
                {
                    Directory.CreateDirectory(_options.InstallPath);
                }

                await ReportProgressAsync(drivePath, "Restoring from backup", 50);
                await RunProcessAsync("cp", new[] { "-ra", $"{backupDir}/.", _options.InstallPath }, true);

                await ApplyPermissionsAsync();

                await ReportProgressAsync(drivePath, "Restarting original service", 90);
                await ControlMainServiceAsync("start", true);
                string restoredVersion = await GetSoftwareVersionAsync(Path.Combine(_options.InstallPath, _options.ConfigFileName));
                await LogCyberSecurityEventAsync(drivePath, $"FRMC Health Status: FRMC running (Rollback from {currentVersion} to {restoredVersion})");

                bool rollbackBitSuccess = await RunBuiltInTestsAsync(drivePath, stoppingToken);
                if (rollbackBitSuccess)
                {
                    _logger.LogInformation("Rollback successful.");
                    await ReportProgressAsync(drivePath, "Rollback Successful");
                }
                else
                {
                    _logger.LogCritical("Rollback FAILED: Backup version is also failing BIT!");
                    await ReportProgressAsync(drivePath, "Critical Error: Rollback BIT Failure");
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Exception during rollback");
                await ReportProgressAsync(drivePath, $"Rollback Error: {ex.Message}");
            }
        }

        private async Task ApplyPermissionsAsync()
        {
            _logger.LogInformation("Applying permissions to {Path}", _options.InstallPath);
            await RunProcessAsync("chmod", new[] { "755", _options.InstallPath }, false);

            string scriptsDir = Path.Combine(_options.InstallPath, "Scripts");
            if (Directory.Exists(scriptsDir))
            {
                foreach (var script in Directory.GetFiles(scriptsDir, "*.sh"))
                {
                    await NormalizeUnixLineEndingsAsync(script);
                    await RunProcessAsync("chmod", new[] { "+x", script }, false);
                }
            }

            if (OperatingSystem.IsLinux() && Environment.UserName == "root")
            {
                await RunProcessAsync("chown", new[] { "-R", $"{_options.AppUser}:{_options.AppUser}", _options.InstallPath }, false);
            }
        }

        private async Task NormalizeUnixLineEndingsAsync(string filePath)
        {
            try
            {
                string raw = await File.ReadAllTextAsync(filePath);
                string clean = raw.Replace("\r\n", "\n").Replace("\r", "");
                if (!string.Equals(raw, clean, StringComparison.Ordinal))
                {
                    await File.WriteAllTextAsync(filePath, clean, new UTF8Encoding(false));
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to normalize line endings for {Script}", filePath);
            }
        }

        private Task ControlMainServiceAsync(string action, bool throwOnError)
        {
            if (OperatingSystem.IsLinux() && Environment.UserName != "root")
                return RunProcessAsync("sudo", new[] { "-n", "systemctl", action, _options.MainServiceName }, throwOnError);

            return RunProcessAsync("systemctl", new[] { action, _options.MainServiceName }, throwOnError);
        }

        private static void SafeDeleteDirectory(string path)
        {
            try
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, true);
            }
            catch { }
        }

        private async Task<bool> RunBuiltInTestsAsync(string? drivePath, CancellationToken stoppingToken)
        {
            _logger.LogInformation("Waiting for service to stabilize (15s)...");
            await Task.Delay(15000, stoppingToken);

            bool isActive = await CheckServiceActiveAsync(_options.MainServiceName);
            if (!isActive)
            {
                _logger.LogWarning("BIT: Service {ServiceName} is NOT active after restart", _options.MainServiceName);
                return false;
            }

            _logger.LogInformation("BIT: Service is active.");
            return true;
        }

        private async Task<bool> CheckServiceActiveAsync(string serviceName)
        {
            try
            {
                var (exitCode, output, _) = await RunProcessWithOutputAsync("systemctl", new[] { "is-active", serviceName });
                return exitCode == 0 && output.Trim() == "active";
            }
            catch { return false; }
        }

        private async Task RunProcessAsync(string command, IEnumerable<string> args, bool throwOnError = false)
        {
            var (_, _, _) = await RunProcessWithOutputAsync(command, args, throwOnError);
        }

        private async Task<(int ExitCode, string StdOut, string StdErr)> RunProcessWithOutputAsync(string command, IEnumerable<string> args, bool throwOnError = false)
        {
            try
            {
                var psi = new ProcessStartInfo
                {
                    FileName = command,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true
                };
                foreach (var arg in args)
                    psi.ArgumentList.Add(arg);

                using var process = Process.Start(psi);
                if (process == null)
                    throw new Exception($"Failed to start process: {command}");

                string stdout = await process.StandardOutput.ReadToEndAsync();
                string stderr = await process.StandardError.ReadToEndAsync();
                await process.WaitForExitAsync();

                if (process.ExitCode != 0)
                {
                    string msg = $"Command '{command} {string.Join(" ", args)}' exited with code {process.ExitCode}: {stderr}";
                    _logger.LogWarning(msg);
                    if (throwOnError) throw new Exception(msg);
                }

                return (process.ExitCode, stdout, stderr);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error running command {Command}", command);
                if (throwOnError) throw;
                return (-1, string.Empty, ex.Message);
            }
        }

        private async Task<string> GetSoftwareVersionAsync(string filePath)
        {
            try
            {
                if (!File.Exists(filePath)) return "0.0.0";
                var jsonContent = await File.ReadAllTextAsync(filePath);
                using var doc = JsonDocument.Parse(jsonContent);
                if (doc.RootElement.TryGetProperty("SoftwareVersion", out var versionProp))
                {
                    return versionProp.GetString() ?? "0.0.0";
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Failed to read version from {Path}: {Message}", filePath, ex.Message);
            }
            return "0.0.0";
        }

        private string GetSoftwareVersionFromZip(string zipPath, string configFileName)
        {
            try
            {
                using ZipArchive archive = ZipFile.OpenRead(zipPath);
                var entry = archive.GetEntry(configFileName);
                if (entry != null)
                {
                    using var stream = entry.Open();
                    using var doc = JsonDocument.Parse(stream);
                    if (doc.RootElement.TryGetProperty("SoftwareVersion", out var versionProp))
                    {
                        return versionProp.GetString() ?? "0.0.0";
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Failed to read version from ZIP {Path}: {Message}", zipPath, ex.Message);
            }
            return "0.0.0";
        }

        private bool IsNewerVersion(string currentVersion, string newVersion)
        {
            try
            {
                if (Version.TryParse(currentVersion, out var current) && Version.TryParse(newVersion, out var @new))
                {
                    return @new > current;
                }
            }
            catch { }
            return false;
        }
    }
}
