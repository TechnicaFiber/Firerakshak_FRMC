using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Net.WebSockets;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using FireRakshak.FRMC.Core.Models;
using Microsoft.Extensions.Logging;

namespace FireRakshak.FRMC.Managers.ServiceManager
{
    /// <summary>
    /// Handles authenticated Manufacturer OTA package uploads over the Control WebSocket
    /// and hands verified packages off to UpdateAgent via /dev/shm/frmc_ota.
    /// </summary>
    public static class FrmcUpdateHandler
    {
        private const long MaxPackageBytes = 200L * 1024 * 1024; // 200 MB cap

        private sealed class UploadSessionState
        {
            public string UploadId { get; init; } = string.Empty;
            public string FileName { get; init; } = string.Empty;
            public long ExpectedSize { get; init; }
            public string? ExpectedSha256 { get; init; }
            public string PartPath { get; init; } = string.Empty;
            public long BytesReceived { get; set; }
            public SemaphoreSlim FileLock { get; } = new SemaphoreSlim(1, 1);
        }

        private static readonly ConcurrentDictionary<string, UploadSessionState> ActiveUploads =
            new ConcurrentDictionary<string, UploadSessionState>(StringComparer.Ordinal);

        private static string GetStagingDirectory()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                return "/dev/shm/frmc_ota";

            return Path.Combine(Path.GetTempPath(), "frmc_ota");
        }

        private static string GetStatusFilePath() => Path.Combine(GetStagingDirectory(), "status.json");

        private static void EnsureStagingDirectory()
        {
            string dir = GetStagingDirectory();
            Directory.CreateDirectory(dir);
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                try
                {
                    File.SetUnixFileMode(dir,
                        UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
                        UnixFileMode.GroupRead | UnixFileMode.GroupWrite | UnixFileMode.GroupExecute |
                        UnixFileMode.OtherRead | UnixFileMode.OtherWrite | UnixFileMode.OtherExecute);
                }
                catch { }
            }
        }

        public static async Task HandleBeginAsync(
            WebSocketMessage message,
            WebSocket webSocket,
            Func<WebSocket, WebSocketMessage, CancellationToken, Task> sendResponse,
            ILogger logger,
            CancellationToken ct)
        {
            const string respType = "BeginFrmcUpdateUpload_response";
            try
            {
                string fileName = message.Payload.TryGetProperty("FileName", out var fnProp)
                    ? Path.GetFileName(fnProp.GetString() ?? string.Empty)
                    : string.Empty;
                long fileSize = message.Payload.TryGetProperty("FileSize", out var fsProp)
                    ? fsProp.GetInt64()
                    : 0;
                string? sha256 = message.Payload.TryGetProperty("Sha256", out var shaProp)
                    ? shaProp.GetString()?.Trim()
                    : null;

                if (string.IsNullOrWhiteSpace(fileName) ||
                    !fileName.EndsWith(".zip", StringComparison.OrdinalIgnoreCase))
                {
                    await SendErrorAsync(webSocket, sendResponse, respType, "Invalid package filename (.zip required).", ct);
                    return;
                }

                string expectedDeviceId = GetExpectedDeviceId(logger);
                if (!IsMatchingPackageFileName(fileName, expectedDeviceId, out _))
                {
                    await SendErrorAsync(
                        webSocket,
                        sendResponse,
                        respType,
                        $"Device ID mismatch: expected '{expectedDeviceId}.zip' or '{expectedDeviceId}_f.zip', got '{fileName}'.",
                        ct);
                    return;
                }

                if (fileSize <= 0 || fileSize > MaxPackageBytes)
                {
                    await SendErrorAsync(webSocket, sendResponse, respType, $"Package size {fileSize} bytes is out of allowed range (1 B - 200 MB).", ct);
                    return;
                }

                if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                {
                    bool agentActive = await IsUpdateAgentActiveAsync(ct);
                    if (!agentActive)
                    {
                        await SendErrorAsync(webSocket, sendResponse, respType, "UpdateAgent service (update_agent.service) is not running on the board.", ct);
                        return;
                    }
                }

                EnsureStagingDirectory();
                CleanupStalePartFiles();

                string uploadId = Guid.NewGuid().ToString("N");
                string partPath = Path.Combine(GetStagingDirectory(), $"{uploadId}.zip.part");

                await using (var fs = new FileStream(partPath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    // Create empty staging file
                }

                if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                {
                    try
                    {
                        File.SetUnixFileMode(partPath,
                            UnixFileMode.UserRead | UnixFileMode.UserWrite |
                            UnixFileMode.GroupRead | UnixFileMode.GroupWrite |
                            UnixFileMode.OtherRead);
                    }
                    catch { }
                }

                var state = new UploadSessionState
                {
                    UploadId = uploadId,
                    FileName = fileName,
                    ExpectedSize = fileSize,
                    ExpectedSha256 = sha256,
                    PartPath = partPath,
                    BytesReceived = 0
                };

                ActiveUploads[uploadId] = state;
                logger.LogInformation("OTA upload started: UploadId={UploadId}, File={File}, Size={Size} bytes",
                    uploadId, fileName, fileSize);

                await sendResponse(webSocket, new WebSocketMessage(
                    respType,
                    JsonSerializer.SerializeToElement(new
                    {
                        Success = true,
                        UploadId = uploadId
                    })), ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "BeginFrmcUpdateUpload failed");
                await SendErrorAsync(webSocket, sendResponse, respType, ex.Message, ct);
            }
        }

        public static async Task HandleChunkAsync(
            WebSocketMessage message,
            WebSocket webSocket,
            Func<WebSocket, WebSocketMessage, CancellationToken, Task> sendResponse,
            ILogger logger,
            CancellationToken ct)
        {
            const string respType = "UploadFrmcUpdateChunk_response";
            try
            {
                string uploadId = message.Payload.TryGetProperty("UploadId", out var idProp)
                    ? (idProp.GetString() ?? string.Empty)
                    : string.Empty;
                int chunkIndex = message.Payload.TryGetProperty("ChunkIndex", out var idxProp)
                    ? idxProp.GetInt32()
                    : -1;
                string? base64Data = message.Payload.TryGetProperty("Data", out var dataProp)
                    ? dataProp.GetString()
                    : null;

                if (string.IsNullOrWhiteSpace(uploadId) || !ActiveUploads.TryGetValue(uploadId, out var state))
                {
                    await SendErrorAsync(webSocket, sendResponse, respType, "Unknown or expired upload session.", ct);
                    return;
                }

                if (string.IsNullOrEmpty(base64Data))
                {
                    await SendErrorAsync(webSocket, sendResponse, respType, "Chunk payload is empty.", ct);
                    return;
                }

                byte[] bytes = Convert.FromBase64String(base64Data);

                await state.FileLock.WaitAsync(ct);
                try
                {
                    if (state.BytesReceived + bytes.Length > state.ExpectedSize)
                    {
                        await SendErrorAsync(webSocket, sendResponse, respType, "Received bytes exceed declared FileSize.", ct);
                        return;
                    }

                    await using var fs = new FileStream(state.PartPath, FileMode.Append, FileAccess.Write, FileShare.None);
                    await fs.WriteAsync(bytes, 0, bytes.Length, ct);
                    state.BytesReceived += bytes.Length;
                }
                finally
                {
                    state.FileLock.Release();
                }

                await sendResponse(webSocket, new WebSocketMessage(
                    respType,
                    JsonSerializer.SerializeToElement(new
                    {
                        Success = true,
                        UploadId = uploadId,
                        ChunkIndex = chunkIndex,
                        BytesReceived = state.BytesReceived
                    })), ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "UploadFrmcUpdateChunk failed");
                await SendErrorAsync(webSocket, sendResponse, respType, ex.Message, ct);
            }
        }

        public static async Task HandleCompleteAsync(
            WebSocketMessage message,
            WebSocket webSocket,
            Func<WebSocket, WebSocketMessage, CancellationToken, Task> sendResponse,
            ILogger logger,
            string requestedBy,
            CancellationToken ct)
        {
            const string respType = "CompleteFrmcUpdateUpload_response";
            UploadSessionState? state = null;
            string uploadId = string.Empty;

            try
            {
                uploadId = message.Payload.TryGetProperty("UploadId", out var idProp)
                    ? (idProp.GetString() ?? string.Empty)
                    : string.Empty;

                if (string.IsNullOrWhiteSpace(uploadId) || !ActiveUploads.TryRemove(uploadId, out state))
                {
                    await SendErrorAsync(webSocket, sendResponse, respType, "Unknown or expired upload session.", ct);
                    return;
                }

                await state.FileLock.WaitAsync(ct);
                try
                {
                    if (!File.Exists(state.PartPath))
                    {
                        await SendErrorAsync(webSocket, sendResponse, respType, "Uploaded temporary file is missing.", ct);
                        return;
                    }

                    var fileInfo = new FileInfo(state.PartPath);
                    if (fileInfo.Length != state.ExpectedSize)
                    {
                        TryDeleteFile(state.PartPath);
                        await SendErrorAsync(webSocket, sendResponse, respType,
                            $"Size mismatch: expected {state.ExpectedSize} bytes, got {fileInfo.Length} bytes.", ct);
                        return;
                    }

                    if (!string.IsNullOrWhiteSpace(state.ExpectedSha256))
                    {
                        string actualSha;
                        await using (var fs = File.OpenRead(state.PartPath))
                        using (var sha = SHA256.Create())
                        {
                            byte[] hash = await sha.ComputeHashAsync(fs, ct);
                            actualSha = Convert.ToHexString(hash);
                        }

                        if (!string.Equals(actualSha, state.ExpectedSha256, StringComparison.OrdinalIgnoreCase))
                        {
                            TryDeleteFile(state.PartPath);
                            await SendErrorAsync(webSocket, sendResponse, respType, "SHA-256 checksum mismatch on uploaded package.", ct);
                            return;
                        }
                    }

                    string stagedZipName = $"{uploadId}.zip";
                    string stagedZipPath = Path.Combine(GetStagingDirectory(), stagedZipName);
                    File.Move(state.PartPath, stagedZipPath, overwrite: true);

                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                    {
                        try
                        {
                            File.SetUnixFileMode(stagedZipPath,
                                UnixFileMode.UserRead | UnixFileMode.UserWrite |
                                UnixFileMode.GroupRead | UnixFileMode.GroupWrite |
                                UnixFileMode.OtherRead | UnixFileMode.OtherWrite);
                        }
                        catch { }
                    }

                    await WriteInitialQueuedStatusAsync(uploadId, state.FileName, ct);

                    string triggerTmp = Path.Combine(GetStagingDirectory(), "trigger.json.tmp");
                    string triggerPath = Path.Combine(GetStagingDirectory(), "trigger.json");
                    var triggerJson = JsonSerializer.Serialize(new
                    {
                        RequestId = uploadId,
                        FileName = state.FileName,
                        StagedFile = stagedZipName,
                        RequestedBy = requestedBy,
                        QueuedAtUtc = DateTime.UtcNow.ToString("O")
                    }, new JsonSerializerOptions { WriteIndented = true });

                    await File.WriteAllTextAsync(triggerTmp, triggerJson, ct);
                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                    {
                        try
                        {
                            File.SetUnixFileMode(triggerTmp,
                                UnixFileMode.UserRead | UnixFileMode.UserWrite |
                                UnixFileMode.GroupRead | UnixFileMode.GroupWrite |
                                UnixFileMode.OtherRead | UnixFileMode.OtherWrite);
                        }
                        catch { }
                    }
                    File.Move(triggerTmp, triggerPath, overwrite: true);
                }
                finally
                {
                    state.FileLock.Release();
                }

                logger.LogInformation("OTA package verified & queued for UpdateAgent: RequestId={RequestId}, File={File}, User={User}",
                    uploadId, state.FileName, requestedBy);

                await sendResponse(webSocket, new WebSocketMessage(
                    respType,
                    JsonSerializer.SerializeToElement(new
                    {
                        Success = true,
                        RequestId = uploadId,
                        Message = "Package verified and handed off to UpdateAgent."
                    })), ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "CompleteFrmcUpdateUpload failed for {UploadId}", uploadId);
                if (state != null) TryDeleteFile(state.PartPath);
                await SendErrorAsync(webSocket, sendResponse, respType, ex.Message, ct);
            }
        }

        public static async Task HandleStatusAsync(
            WebSocket webSocket,
            Func<WebSocket, WebSocketMessage, CancellationToken, Task> sendResponse,
            string currentFrmcVersion,
            ILogger logger,
            CancellationToken ct)
        {
            const string respType = "GetFrmcUpdateStatus_response";
            try
            {
                string expectedDeviceId = GetExpectedDeviceId(logger);
                string statusPath = GetStatusFilePath();
                if (!File.Exists(statusPath))
                {
                    await sendResponse(webSocket, new WebSocketMessage(
                        respType,
                        JsonSerializer.SerializeToElement(new
                        {
                            Success = true,
                            Found = false,
                            RequestId = string.Empty,
                            State = "Idle",
                            Message = "No OTA update status recorded.",
                            Progress = 0,
                            Version = currentFrmcVersion,
                            UpdateSuccess = (bool?)null,
                            CurrentFrmcVersion = currentFrmcVersion,
                            ExpectedDeviceId = expectedDeviceId
                        })), ct);
                    return;
                }

                string json = await File.ReadAllTextAsync(statusPath, ct);
                using var doc = JsonDocument.Parse(json);
                var root = doc.RootElement;

                string requestId = root.TryGetProperty("RequestId", out var rProp) ? (rProp.GetString() ?? string.Empty) : string.Empty;
                string state = root.TryGetProperty("State", out var sProp) ? (sProp.GetString() ?? "Unknown") : "Unknown";
                string msg = root.TryGetProperty("Message", out var mProp) ? (mProp.GetString() ?? string.Empty) : string.Empty;
                int progress = root.TryGetProperty("Progress", out var pProp) && pProp.TryGetInt32(out int pVal) ? pVal : 0;
                string ver = root.TryGetProperty("Version", out var vProp) ? (vProp.GetString() ?? string.Empty) : string.Empty;
                bool? updateSuccess = root.TryGetProperty("Success", out var okProp) &&
                    (okProp.ValueKind == JsonValueKind.True || okProp.ValueKind == JsonValueKind.False)
                    ? okProp.GetBoolean()
                    : (bool?)null;

                await sendResponse(webSocket, new WebSocketMessage(
                    respType,
                    JsonSerializer.SerializeToElement(new
                    {
                        Success = true,
                        Found = true,
                        RequestId = requestId,
                        State = state,
                        Message = msg,
                        Progress = progress,
                        Version = ver,
                        UpdateSuccess = updateSuccess,
                        CurrentFrmcVersion = currentFrmcVersion,
                        ExpectedDeviceId = expectedDeviceId
                    })), ct);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "GetFrmcUpdateStatus failed");
                await SendErrorAsync(webSocket, sendResponse, respType, ex.Message, ct);
            }
        }

        private static string GetExpectedDeviceId(ILogger? logger)
        {
            string[] candidates = RuntimeInformation.IsOSPlatform(OSPlatform.Linux)
                ? new[] { "/data/update_agent/appsettings.json", "/opt/update_agent/appsettings.json" }
                : new[] { Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "appsettings.json") };

            foreach (string path in candidates)
            {
                try
                {
                    if (!File.Exists(path))
                        continue;

                    string json = File.ReadAllText(path);
                    using var doc = JsonDocument.Parse(json);
                    if (doc.RootElement.TryGetProperty("UpdateOptions", out var opts) &&
                        opts.TryGetProperty("DeviceId", out var idProp))
                    {
                        string? devId = idProp.GetString()?.Trim();
                        if (!string.IsNullOrWhiteSpace(devId))
                            return devId;
                    }
                }
                catch (Exception ex)
                {
                    logger?.LogWarning(ex, "Unable to read UpdateOptions:DeviceId from {Path}", path);
                }
            }

            return "ABCD123";
        }

        private static bool IsMatchingPackageFileName(string fileName, string expectedDeviceId, out bool isForce)
        {
            string regularName = $"{expectedDeviceId}.zip";
            string forceName = $"{expectedDeviceId}_f.zip";

            if (string.Equals(fileName, forceName, StringComparison.OrdinalIgnoreCase))
            {
                isForce = true;
                return true;
            }

            if (string.Equals(fileName, regularName, StringComparison.OrdinalIgnoreCase))
            {
                isForce = false;
                return true;
            }

            isForce = false;
            return false;
        }

        private static async Task WriteInitialQueuedStatusAsync(string requestId, string fileName, CancellationToken ct)
        {
            string statusPath = GetStatusFilePath();
            string tmpPath = statusPath + ".tmp";
            string json = JsonSerializer.Serialize(new
            {
                RequestId = requestId,
                State = "Queued",
                Message = $"Package '{fileName}' queued for UpdateAgent...",
                Progress = 2,
                Version = string.Empty,
                Success = (bool?)null,
                UpdatedAtUtc = DateTime.UtcNow.ToString("O")
            }, new JsonSerializerOptions { WriteIndented = true });

            await File.WriteAllTextAsync(tmpPath, json, ct);
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                try
                {
                    File.SetUnixFileMode(tmpPath,
                        UnixFileMode.UserRead | UnixFileMode.UserWrite |
                        UnixFileMode.GroupRead | UnixFileMode.OtherRead);
                }
                catch { }
            }
            File.Move(tmpPath, statusPath, overwrite: true);
        }

        private static void CleanupStalePartFiles()
        {
            try
            {
                string dir = GetStagingDirectory();
                if (!Directory.Exists(dir)) return;

                foreach (string part in Directory.GetFiles(dir, "*.zip.part"))
                {
                    var info = new FileInfo(part);
                    if ((DateTime.UtcNow - info.LastWriteTimeUtc) > TimeSpan.FromMinutes(10))
                    {
                        TryDeleteFile(part);
                    }
                }
            }
            catch { }
        }

        private static async Task<bool> IsUpdateAgentActiveAsync(CancellationToken ct)
        {
            foreach (string svc in new[] { "update_agent.service", "firerakshak-update.service" })
            {
                try
                {
                    var psi = new ProcessStartInfo
                    {
                        FileName = "systemctl",
                        RedirectStandardOutput = true,
                        RedirectStandardError = true,
                        UseShellExecute = false,
                        CreateNoWindow = true
                    };
                    psi.ArgumentList.Add("is-active");
                    psi.ArgumentList.Add(svc);

                    using var proc = Process.Start(psi);
                    if (proc != null)
                    {
                        string output = await proc.StandardOutput.ReadToEndAsync(ct);
                        await proc.WaitForExitAsync(ct);
                        if (proc.ExitCode == 0 && string.Equals(output.Trim(), "active", StringComparison.Ordinal))
                            return true;
                    }
                }
                catch { }
            }
            return false;
        }

        private static async Task SendErrorAsync(
            WebSocket webSocket,
            Func<WebSocket, WebSocketMessage, CancellationToken, Task> sendResponse,
            string responseType,
            string error,
            CancellationToken ct)
        {
            await sendResponse(webSocket, new WebSocketMessage(
                responseType,
                JsonSerializer.SerializeToElement(new
                {
                    Success = false,
                    Error = error
                })), ct);
        }

        private static void TryDeleteFile(string path)
        {
            try
            {
                if (File.Exists(path)) File.Delete(path);
            }
            catch { }
        }
    }
}
