using FireRakshak.FRMC.Core.Enums;
using FireRakshak.FRMC.Core.EventAggregator;
using FireRakshak.FRMC.Core.Events;
using FireRakshak.FRMC.Managers.SystemHealthManager;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Ports;
using System.Threading;
using System.Threading.Tasks;

namespace FireRakshak.FRMC.Managers.RS232Manager
{
    public class RS232Manager : IRS232Manager, IDisposable
    {
        private readonly IEventAggregator _eventAggregator;
        private readonly ILogger<RS232Manager> _logger;
        private readonly IConfiguration _configuration;
        private readonly ISystemHealthManager _systemHealthManager;

        private SerialPort? _serialPort;
        private CancellationTokenSource? _cts;
        private Task? _listenerTask;
        private Thread? _heartbeatThread;

        // All serial port writes MUST acquire this lock to prevent byte interleaving.
        private readonly object _serialWriteLock = new();

        private const byte START = 0xAA;
        private const byte END = 0x55;

        private const byte CMD_HEARTBEAT = 0x01;
        private const byte CMD_LASER = 0x02;        // Push Button (Laser Toggle)
        private const byte CMD_LASER_ON = 0x07;     // Toggle Switch Laser ON
        private const byte CMD_LASER_OFF = 0x08;    // Toggle Switch Laser OFF
        private const byte CMD_RESET = 0x03;
        private const byte CMD_SHUTDOWN = 0x04;
        private const byte CMD_SYNC = 0x05;
        private const byte CMD_RELAY = 0x10;

        private const byte RELAY_ON = 0x01;
        private const byte RELAY_OFF = 0x00;

        private string _portName = "COM1";
        private int _baudRate = 115200;

        public bool IsRunning { get; private set; }

        private readonly Dictionary<byte, bool> _relayStateCache = new();

        // Thread-safe state flags (accessed from heartbeat loop, event handlers, and frame handler)
        private volatile bool _laser;
        private volatile bool _alarm;

        private double _jsonPumpCurrent = 90.0;  // Default pump current (mA) - updated from health checks (protected by _laserCommandLock)

        // Fix for race condition: ignore device state updates briefly after command
        private volatile bool _laserCommandPending;
        private DateTime _laserCommandTime;
        private readonly object _laserCommandLock = new();
        private DateTime _lastReconnectLogUtc = DateTime.MinValue;

        public RS232Manager(
            IEventAggregator eventAggregator,
            ILogger<RS232Manager> logger,
            IConfiguration configuration,
            ISystemHealthManager systemHealthManager)
        {
            _eventAggregator = eventAggregator;
            _logger = logger;
            _configuration = configuration;
            _systemHealthManager = systemHealthManager;

            LoadConfiguration();

            // EXISTING
            _eventAggregator.Subscribe<HealthParameterChangedEvent>(HandleHealthParameterChangedEvent);
            _eventAggregator.Subscribe<AlarmResetRequestedEvent>(HandleAlarmResetRequestedEvent);



        }

        private void LoadConfiguration()
        {
            _portName = _configuration["RS232:PortName"] ?? "COM4";
            _baudRate = int.Parse(_configuration["RS232:BaudRate"] ?? "115200");
        }

        // ================= START =================
        private List<string> GetCandidatePorts()
        {
            var candidates = new List<string>();
            if (!OperatingSystem.IsLinux())
            {
                candidates.Add(_portName);
                return candidates;
            }

            if (File.Exists(_portName))
                candidates.Add(_portName);

            try
            {
                var usbPorts = Directory.GetFiles("/dev", "ttyUSB*");
                Array.Sort(usbPorts, StringComparer.Ordinal);
                foreach (var usbPort in usbPorts)
                {
                    if (!string.Equals(usbPort, _portName, StringComparison.Ordinal))
                        candidates.Add(usbPort);
                }
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Failed to scan /dev/ttyUSB*");
            }

            if (candidates.Count == 0)
                candidates.Add(_portName);

            return candidates;
        }

        private string OpenFirstAvailablePort(CancellationToken token)
        {
            Exception? lastError = null;
            foreach (var candidate in GetCandidatePorts())
            {
                SerialPort? newPort = null;
                try
                {
                    newPort = new SerialPort(candidate, _baudRate)
                    {
                        ReadTimeout = 500,
                        WriteTimeout = 500
                    };
                    newPort.Open();

                    _serialPort = newPort;
                    _listenerTask = Task.Run(() => ListenAsync(newPort, token), token);
                    return candidate;
                }
                catch (Exception ex)
                {
                    lastError = ex;
                    if (newPort != null)
                    {
                        var deadPort = newPort;
                        _ = Task.Run(() =>
                        {
                            SafeClosePort(deadPort);
                            SafeDisposePort(deadPort);
                        });
                    }
                }
            }

            throw lastError ?? new IOException($"No available RS232 port matching {_portName}");
        }

        public Task StartAsync()
        {
            ClosePort(waitForDispose: true);

            _cts?.Dispose();
            _cts = new CancellationTokenSource();
            IsRunning = true;

            try
            {
                var openedPort = OpenFirstAvailablePort(_cts.Token);
                _logger.LogInformation("RS232Manager started successfully on {Port}", openedPort);
            }
            catch (Exception ex)
            {
                // Keep service alive and let HeartbeatLoop connect once USB-RS232 is plugged in
                _logger.LogWarning(ex, "RS232 port {Port} unavailable at startup — heartbeat loop will auto-connect when plugged in", _portName);
            }

            // Heartbeat runs on a dedicated high-priority thread so it
            // cannot be starved by threadpool work (DTS reads, WS broadcasts, etc.).
            _heartbeatThread = new Thread(() => HeartbeatLoop(_cts.Token))
            {
                Name = "RS232-Heartbeat",
                Priority = ThreadPriority.AboveNormal,
                IsBackground = true
            };
            _heartbeatThread.Start();

            return Task.CompletedTask;
        }

        // ================= HEARTBEAT LOOP =================
        // Runs on a dedicated Thread (not threadpool) with AboveNormal priority.
        // Outer loop owns reconnection; inner loop sends heartbeats with
        // Stopwatch-based absolute deadline tracking (no drift accumulation).
        private void HeartbeatLoop(CancellationToken token)
        {
            const int RECONNECT_MS = 3000;

            while (!token.IsCancellationRequested)
            {
                var port = _serialPort;
                if (port == null || !port.IsOpen)
                {
                    // Port lost — attempt to reconnect
                    TryReconnect(token);
                    if (!token.IsCancellationRequested && (_serialPort == null || !_serialPort.IsOpen))
                        Thread.Sleep(RECONNECT_MS);
                    continue;
                }

                // Connected — run steady-state heartbeat with deterministic timing.
                // Returns when connection is lost or cancellation is requested.
                HeartbeatSteadyState(token);
            }
        }

        /// <summary>
        /// Sends heartbeats at a precise 1 s interval using absolute deadline
        /// tracking (nextTickMs += INTERVAL). Sleep‑return‑late errors never
        /// accumulate because the next deadline is always relative to the
        /// single Stopwatch origin, not to the previous wake-up time.
        /// </summary>
        private void HeartbeatSteadyState(CancellationToken token)
        {
            const int INTERVAL_MS = 1000;
            var sw = Stopwatch.StartNew();
            long nextTickMs = 0; // first heartbeat fires immediately after (re)connect

            while (!token.IsCancellationRequested)
            {
                if (!TrySendHeartbeat())
                    return;

                nextTickMs += INTERVAL_MS;
                int sleepMs = (int)(nextTickMs - sw.ElapsedMilliseconds);
                if (sleepMs > 0)
                    Thread.Sleep(sleepMs);
            }
        }

        private bool TrySendHeartbeat()
        {
            var port = _serialPort;
            if (port == null || !port.IsOpen)
                return false;

            try
            {
                SendHeartbeat();
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "RS232 heartbeat write failed — closing port for reconnect");
                ClosePort(waitForDispose: false);
                return false;
            }
        }

        // ================= RECONNECT =================
        private void TryReconnect(CancellationToken token)
        {
            ClosePort(waitForDispose: false);

            try
            {
                var openedPort = OpenFirstAvailablePort(token);
                _lastReconnectLogUtc = DateTime.MinValue;
                _logger.LogWarning("RS232 reconnected successfully on {Port}", openedPort);
            }
            catch (Exception ex)
            {
                var now = DateTime.UtcNow;
                if ((now - _lastReconnectLogUtc).TotalSeconds >= 15)
                {
                    _lastReconnectLogUtc = now;
                    _logger.LogWarning("RS232 waiting for {Port} ({Reason}) — retrying every 3s", _portName, ex.Message);
                }
            }
        }

        private void ClosePort(bool waitForDispose = false)
        {
            var port = Interlocked.Exchange(ref _serialPort, null);
            if (port == null)
                return;

            // Dispose off the heartbeat thread so a vanished USB tty never stalls reconnection
            Action cleanup = () =>
            {
                SafeClosePort(port);
                SafeDisposePort(port);
                _logger.LogWarning("RS232 port closed");
            };

            if (waitForDispose)
            {
                var task = Task.Run(cleanup);
                task.Wait(TimeSpan.FromSeconds(1));
            }
            else
            {
                _ = Task.Run(cleanup);
            }
        }

        private void SafeClosePort(SerialPort port)
        {
            try
            {
                port.Close();
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Ignored exception while closing RS232 port");
            }
        }

        private void SafeDisposePort(SerialPort port)
        {
            try
            {
                port.Dispose();
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Ignored exception while disposing RS232 port");
            }
        }

        private byte BuildHeartbeatStatus()
        {
            byte status = 0x18; // bits 3 and 4 are hardcoded high (0x08 | 0x10)
            if (_laser) status |= (1 << 0);
            if (_alarm) status |= (1 << 1);
            if (_systemHealthManager.IsHealthBad()) status |= (1 << 2);

            for (byte bit = 5; bit <= 7; bit++)
            {
                byte relayId = (byte)(bit - 3); // bit 5->relay 2, bit 6->relay 3, bit 7->relay 4
                if (_relayStateCache.TryGetValue(relayId, out var rOn) && rOn)
                {
                    status |= (byte)(1 << bit);
                }
            }

            return status;
        }

        private byte BuildHeartbeatrelay_FiberBreak()
        {
            byte relay_FiberBreak = 0x00;

            // Relays 5..11 map to CH2..CH8 (bits 0..6)
            for (byte bit = 0; bit <= 6; bit++)
            {
                byte relayId = (byte)(bit + 5);
                if (_relayStateCache.TryGetValue(relayId, out var chOn) && chOn)
                {
                    relay_FiberBreak |= (byte)(1 << bit);
                }
            }

            return relay_FiberBreak;
        }



        private void SendHeartbeat()
        {
            var port = _serialPort;
            if (port == null || !port.IsOpen)
                return;

            byte status = BuildHeartbeatStatus();
            byte relay_FiberBreak = BuildHeartbeatrelay_FiberBreak();
            byte crc = CRC8_Calc(new[] { CMD_HEARTBEAT, status, relay_FiberBreak }, 3);

            byte[] frame =
            {
                START,
                CMD_HEARTBEAT,
                status,
                relay_FiberBreak,
                crc,
                END
            };

            lock (_serialWriteLock)
            {
                if (!ReferenceEquals(_serialPort, port) || !port.IsOpen)
                    return;
                port.Write(frame, 0, frame.Length);
            }

            _logger.LogWarning("<<<HEARTBEAT>>> laser={Laser} | alarm={Alarm} | fault={Fault} | hooter={Hooter} | status=0x{Status:X2} | relay_FiberBreak=0x{relay_FiberBreak:X2} pending={Pending}",
                _laser, _alarm, _systemHealthManager.IsHealthBad(), true, status, relay_FiberBreak, _laserCommandPending);
        }

        // ================= HEALTH EVENTS =================
        private Task HandleHealthParameterChangedEvent(HealthParameterChangedEvent ev)
        {
            if (ev.Parameter == HealthParameter.PumpCurrent)
            {
                ProcessPumpCurrentUpdate(Convert.ToDouble(ev.Value));
            }
            else if (ev.Parameter == HealthParameter.LaserCurrent)
            {
                var dfbValue = Convert.ToDouble(ev.Value);
                if (dfbValue > 0)
                {
                    _logger.LogDebug(
                        ">>>DFB_LASER<<< value={Value}mA (ignored for laser state)",
                        dfbValue);
                }
            }

            return Task.CompletedTask;
        }

        private bool CheckLaserCommandPendingExpired(DateTime now, double pumpCurrentValue, bool newLaserState)
        {
            if (!_laserCommandPending)
                return true;

            var elapsed = (now - _laserCommandTime).TotalSeconds;
            if (elapsed < 2)
            {
                _logger.LogWarning(
                    ">>>PUMP_UPDATE IGNORED<<< value={Value}mA | would_be={NewState} | current_laser={CurrentState} | elapsed={Elapsed:F2}s | reason=PENDING_COMMAND",
                    pumpCurrentValue, newLaserState, _laser, elapsed);
                return false;
            }

            _logger.LogWarning(
                ">>>PUMP_PENDING EXPIRED<<< elapsed={Elapsed:F2}s | clearing pending flag",
                elapsed);

            _laserCommandPending = false;
            return true;
        }

        private void ProcessPumpCurrentUpdate(double pumpCurrentValue)
        {
            var newLaserState = pumpCurrentValue > 0;
            var now = DateTime.UtcNow;

            bool previousState;
            bool laserStateChanged = false;
            bool pumpValueChanged = false;

            lock (_laserCommandLock)
            {
                if (!CheckLaserCommandPendingExpired(now, pumpCurrentValue, newLaserState))
                    return;

                previousState = _laser;

                // Detect laser state change
                if (previousState != newLaserState)
                {
                    laserStateChanged = true;
                    _laser = newLaserState;
                }

                // Detect pump current value change (only if > 0)
                if (pumpCurrentValue > 0 && Math.Abs(pumpCurrentValue - _jsonPumpCurrent) > 0.01)
                {
                    pumpValueChanged = true;
                    _jsonPumpCurrent = pumpCurrentValue;
                }
            }

            // Log ONLY if something actually changed
            if (laserStateChanged || pumpValueChanged)
            {
                _logger.LogWarning(
                    ">>>PUMP_UPDATE ACCEPTED<<< value={Value}mA | laser_changed={PrevState}->{NewState} | stored_pump={StoredPump}mA",
                    pumpCurrentValue,
                    previousState,
                    _laser,
                    _jsonPumpCurrent);
            }
        }



        private Task HandleAlarmResetRequestedEvent(AlarmResetRequestedEvent ev)
        {
            _alarm = false;
            return Task.CompletedTask;
        }



        // ================= LISTENER =================
        // FIXED: Added buffer size limit and frame timeout to prevent overflow
        // Exits cleanly when port is closed/disposed (heartbeat thread handles reconnect)
        private async Task ListenAsync(SerialPort port, CancellationToken token)
        {
            var buffer = new List<byte>();
            DateTime lastByteTime = DateTime.UtcNow;

            while (!token.IsCancellationRequested && ReferenceEquals(_serialPort, port) && port.IsOpen)
            {
                int b = ReadNextByteOrNegative(port, token, buffer);
                if (b == -2)
                    break; // fatal read error or cancelled

                if (b < 0)
                    continue; // timeout

                lastByteTime = await ProcessIncomingByteAsync(buffer, (byte)b, lastByteTime);
            }

            _logger.LogInformation("RS232 listener stopped");
        }

        private int ReadNextByteOrNegative(SerialPort port, CancellationToken token, List<byte> buffer)
        {
            try
            {
                return port.ReadByte();
            }
            catch (TimeoutException)
            {
                return -1;
            }
            catch (OperationCanceledException)
            {
                return -2;
            }
            catch (Exception ex)
            {
                if (!token.IsCancellationRequested && ReferenceEquals(_serialPort, port))
                {
                    _logger.LogWarning(ex, "RS232 read error — listener exiting (heartbeat will reconnect)");
                    buffer.Clear();
                }
                return -2;
            }
        }

        private async Task<DateTime> ProcessIncomingByteAsync(List<byte> buffer, byte b, DateTime lastByteTime)
        {
            const int MAX_FRAME_SIZE = 10;
            const int FRAME_TIMEOUT_MS = 100;
            var now = DateTime.UtcNow;

            // Check for frame timeout (partial frame abandoned)
            if (buffer.Count > 0 && (now - lastByteTime).TotalMilliseconds > FRAME_TIMEOUT_MS)
            {
                _logger.LogWarning("RS232 frame timeout: discarding {Count} bytes", buffer.Count);
                buffer.Clear();
            }

            // Check buffer overflow protection
            if (buffer.Count >= MAX_FRAME_SIZE)
            {
                _logger.LogWarning("RS232 buffer overflow: {Count} bytes, resynchronizing", buffer.Count);
                buffer.Clear();

                if (b != START)
                {
                    _logger.LogDebug("Skipping byte 0x{Byte:X2} during resync", b);
                    return now;
                }
            }

            buffer.Add(b);

            // Validate START byte on first position
            if (buffer.Count == 1 && b != START)
            {
                _logger.LogDebug("Invalid START byte: 0x{Byte:X2}, discarding", b);
                buffer.Clear();
                return now;
            }

            // Check for complete frame
            if (b == END)
            {
                await CompleteFrameAsync(buffer);
            }

            return now;
        }

        private async Task CompleteFrameAsync(List<byte> buffer)
        {
            if (buffer.Count == 5 || buffer.Count == 6)
            {
                await HandleFrameAsync(buffer.ToArray());
            }
            else
            {
                _logger.LogWarning("Invalid frame length: {Count} bytes (expected 5 or 6), discarding", buffer.Count);
            }
            buffer.Clear();
        }

        // ================= FRAME HANDLER =================
        private async Task HandleFrameAsync(byte[] frame)
        {
            if (frame[0] != START || frame[^1] != END)
                return;

            // Validate CRC (CRC is second-to-last byte)
            int crcIndex = frame.Length - 2;
            byte receivedCrc = frame[crcIndex];

            // CRC is calculated over CMD + DATA bytes (positions 1 to crcIndex-1)
            int dataLen = crcIndex - 1;  // Number of bytes to include in CRC
            byte[] crcData = new byte[dataLen];
            Array.Copy(frame, 1, crcData, 0, dataLen);
            byte calculatedCrc = CRC8_Calc(crcData, dataLen);

            if (receivedCrc != calculatedCrc)
            {
                _logger.LogWarning("RS232 CRC mismatch: received=0x{Received:X2}, calculated=0x{Calculated:X2}, discarding frame",
                    receivedCrc, calculatedCrc);
                return;
            }

            byte cmd = frame[1];

            switch (cmd)
            {
                case CMD_LASER:
                    await HandleLaserState(!_laser, ackCmd: CMD_LASER);
                    break;

                case CMD_LASER_ON:
                    await HandleLaserState(true);
                    break;

                case CMD_LASER_OFF:
                    await HandleLaserState(false);
                    break;

                case CMD_RESET:
                    await HandleResetFromStm32();
                    break;

                case CMD_SHUTDOWN:
                    HandleShutdown();
                    break;
                case CMD_SYNC:
                    await HandleSyncRequest();
                    break;
            }
        }

        private async Task HandleLaserState(bool newState, byte? ackCmd = null)
        {
            var previousState = _laser;

            // Ignore duplicate (VERY IMPORTANT)
            if (previousState == newState)
            {
                _logger.LogDebug("Laser already {State}, ignoring", newState);
                SendSimpleAck(ackCmd ?? (newState ? CMD_LASER_ON : CMD_LASER_OFF));
                return;
            }

            // Mark pending
            lock (_laserCommandLock)
            {
                _laserCommandPending = true;
                _laserCommandTime = DateTime.UtcNow;
            }

            _laser = newState;

            try
            {
                if (newState) // ON
                {
                    double pumpCurrentToSet;
                    lock (_laserCommandLock)
                    {
                        pumpCurrentToSet = _jsonPumpCurrent > 0 ? _jsonPumpCurrent : 90.0;
                    }

                    _logger.LogWarning("LASER ON → current={Current}", pumpCurrentToSet);

                    await _eventAggregator.PublishAsync(
                        new LaserControlRequestedEvent(
                            LaserControlType.SetPumpCurrent,
                            pumpCurrentToSet,
                            "STM32"));
                }
                else // OFF
                {
                    _logger.LogWarning("LASER OFF");

                    await _eventAggregator.PublishAsync(
                        new LaserControlRequestedEvent(
                            LaserControlType.SetPumpCurrent,
                            0,
                            "STM32"));
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[RS232] Laser state handling error");
            }

            SendSimpleAck(ackCmd ?? (newState ? CMD_LASER_ON : CMD_LASER_OFF));
        }

        // ================= INTERFACE METHODS (RESTORED) =================
        /// <summary>
        /// Sends a relay command to STM32 via RS232.
        /// Frame format: [START][CMD_RELAY][relayId][status][CRC][END]
        /// </summary>
        /// <param name="relayId">1-based relay ID (1-255)</param>
        /// <param name="turnOn">True for ON (0x01), False for OFF (0x00)</param>
        public Task SendRelayCommandAsync(byte relayId, bool turnOn)
        {
            var port = _serialPort;
            if (port == null || !port.IsOpen)
            {
                _logger.LogWarning("[RELAY] RS232 port not open, cannot send command for relay {RelayId}", relayId);
                return Task.CompletedTask;
            }

            byte status = turnOn ? RELAY_ON : RELAY_OFF;
            _relayStateCache[relayId] = turnOn;

            byte crc = CRC8_Calc(new[] { CMD_RELAY, relayId, status }, 3);

            byte[] frame =
            {
                START,
                CMD_RELAY,
                relayId,    // 1-based relay ID sent directly to STM32
                status,
                crc,
                END
            };

            lock (_serialWriteLock)
            {
                if (!ReferenceEquals(_serialPort, port) || !port.IsOpen)
                    return Task.CompletedTask;
                port.Write(frame, 0, frame.Length);
            }

            _logger.LogInformation(
                "[RELAY] RS232 TX → ID={RelayId} (0x{RelayIdHex:X2}) | {State} | Frame=[{Frame}]",
                relayId,
                relayId,
                turnOn ? "ON" : "OFF",
                BitConverter.ToString(frame));

            return Task.CompletedTask;
        }
        private async Task HandleResetFromStm32()
        {
            _logger.LogWarning("STM32 RESET button pressed → clearing all alarms");

            // 1️⃣ Clear heartbeat alarm bit immediately
            _alarm = false;

            // 2️⃣ Publish reset event (THIS IS THE KEY)
            await _eventAggregator.PublishAsync(
                new AlarmResetRequestedEvent(
                    source: "STM32",
                    timestamp: DateTime.UtcNow));

            // 3️⃣ ACK back to STM32
            SendSimpleAck(CMD_RESET);
        }

        /// <summary>
        /// Handles a sync request from the front panel (sent after watchdog or power-on reset).
        /// Re-sends all ON relay states so the front panel matches the FRMC's current state,
        /// then forces a heartbeat to refresh LED status.
        /// </summary>
        private async Task HandleSyncRequest()
        {
            _logger.LogWarning("[RS232] Front panel sync request received — re-sending all relay states");

            SendSimpleAck(CMD_SYNC);

            // Front panel resets all relays to OFF on boot, so only re-send ON states.
            int count = 0;
            foreach (var kvp in _relayStateCache)
            {
                if (!kvp.Value)
                    continue;

                try
                {
                    await SendRelayCommandAsync(kvp.Key, true);
                    count++;

                    // Pace commands to avoid overflowing the front panel's 256-byte FIFO
                    // (6 bytes/frame, FIFO holds ~42 frames)
                    await Task.Delay(5, _cts?.Token ?? CancellationToken.None);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "[RS232] Resync failed for relay {RelayId}", kvp.Key);
                }
            }

            // Force a heartbeat to refresh LED states on the front panel
            try
            {
                SendHeartbeat();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[RS232] Heartbeat send failed during resync");
            }

            _logger.LogWarning("[RS232] Front panel resync complete: re-sent {Count} relay ON commands", count);
        }
        public Task SetHeartbeatAlarmAsync(bool alarmOn)
        {
            _alarm = alarmOn;
            return Task.CompletedTask;
        }

        // ================= UTILS =================
        private void SendSimpleAck(byte cmd)
        {
            var port = _serialPort;
            if (port == null || !port.IsOpen)
                return;

            byte crc = CRC8_Calc(new[] { cmd, (byte)0x00, (byte)0x00 }, 3);

            byte[] ack =
            {
                START,
                cmd,
                0x00,
                0x00,
                crc,
                END
            };

            lock (_serialWriteLock)
            {
                if (!ReferenceEquals(_serialPort, port) || !port.IsOpen)
                    return;
                port.Write(ack, 0, ack.Length);
            }
        }

        private static byte CRC8_Calc(byte[] data, int len)
        {
            byte crc = 0x00;

            for (int i = 0; i < len; i++)
            {
                crc ^= data[i];
                for (int bit = 0; bit < 8; bit++)
                {
                    crc = (crc & 0x80) != 0
                        ? (byte)((crc << 1) ^ 0x07)
                        : (byte)(crc << 1);
                }
            }

            return crc;
        }

        private void HandleShutdown()
        {
            _logger.LogInformation("******************************System Shutdown command received******************************");
            SendSimpleAck(CMD_SHUTDOWN);

#if WINDOWS
    Process.Start(new ProcessStartInfo
    {
        FileName = "shutdown",
        Arguments = "/s /f /t 0",
        CreateNoWindow = true,
        UseShellExecute = false
    });
#else
            Process.Start(new ProcessStartInfo
            {
                FileName = "/usr/local/sbin/frmc-poweroff",
                UseShellExecute = false
            });
#endif
        }
        // ================= STOP =================
        // FIXED: Proper disposal of SerialPort and safe async-over-sync
        public async Task StopAsync()
        {
            if (!IsRunning)
                return;

            IsRunning = false;
            _logger.LogInformation("Stopping RS232Manager...");

            // Cancel tasks
            if (_cts != null)
            {
                await _cts.CancelAsync();
            }

            await WaitForBackgroundTasksToStopAsync();
            ClosePort(waitForDispose: true);
            DisposeCancellationTokenSource();

            _logger.LogInformation("RS232Manager stopped");
        }

        private async Task WaitForBackgroundTasksToStopAsync()
        {
            try
            {
                await StopListenerTaskAsync();
                StopHeartbeatThread();
            }
            catch (OperationCanceledException)
            {
                // Expected when cancellation occurs
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Exception while waiting for RS232 tasks to complete");
            }
        }

        private async Task StopListenerTaskAsync()
        {
            if (_listenerTask != null)
            {
                await Task.WhenAny(_listenerTask, Task.Delay(2000, CancellationToken.None));
            }
        }

        private void StopHeartbeatThread()
        {
            if (_heartbeatThread != null && _heartbeatThread.IsAlive)
            {
                _heartbeatThread.Join(TimeSpan.FromSeconds(2));
                _heartbeatThread = null;
            }
        }

        private void DisposeCancellationTokenSource()
        {
            try
            {
                _cts?.Dispose();
                _cts = null;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Exception while disposing cancellation token source");
            }
        }

        private bool _disposed;

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed)
                return;

            if (disposing)
            {
                try
                {
                    StopAsync().GetAwaiter().GetResult();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error during RS232Manager disposal");
                }
            }

            _disposed = true;
        }
    }
}